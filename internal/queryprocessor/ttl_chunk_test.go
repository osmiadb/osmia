package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestTTLChunkOriginFenceIdleClockAndNoRewrite(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	l := newEnv(t, true).start(t, clk)
	spy := &spyStatsRecorder{}
	l.stats = spy

	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ttl_t (tn tk_string, id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id), INDEX (exp)) TENANT KEY (tn)"),
		step("CREATE TABLE ttl_del (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspaceTenantOf(tn)
	due := base.Add(10 * time.Minute)
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{
		step(fmt.Sprintf("INSERT INTO ttl_t (id, exp, note) VALUES (1, TIMESTAMP '%s', 'secret'), (2, TIMESTAMP '%s', '')",
			due.UTC().Format(time.RFC3339Nano), due.UTC().Format(time.RFC3339Nano))),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step(fmt.Sprintf("INSERT INTO ttl_del (id, exp) VALUES (1, TIMESTAMP '%s')", due.UTC().Format(time.RFC3339Nano))),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}

	coord := NewJobCoordinator(l)
	ttlTID := tableIDOf(t, l, "ttl_t")
	delTID := tableIDOf(t, l, "ttl_del")

	// Before deadline passes, nothing commits.
	outBefore, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: delTID})
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := outBefore.(TTLChunkCommitted); !ok || len(c.Applied) != 0 {
		t.Fatalf("before deadline outcome = %#v, want empty TTLChunkCommitted", outBefore)
	}

	// Advance virtual clock by 10m on an idle shard (zero entries written).
	if _, err := clk.Advance(10 * time.Minute); err != nil {
		t.Fatalf("advance clock: %v", err)
	}
	spy.mu.Lock()
	txBefore := len(spy.tenantTxs)
	spy.mu.Unlock()

	origAdj := l.adj
	var captured []commitrequest.Request
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			captured = append(captured, req)
			return origAdj.Commit(ctx, req)
		},
	}
	defer func() { l.adj = origAdj }()

	out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{
		TableID: ttlTID,
		Tenant:  opt.Some(kt),
	})
	if err != nil {
		t.Fatal(err)
	}
	c, ok := out.(TTLChunkCommitted)
	if !ok {
		t.Fatalf("outcome = %#v, want TTLChunkCommitted", out)
	}
	if len(c.ClearedColumns) != 1 || c.ClearedColumns[0].Name != "note" || c.ClearedColumns[0].Count != 1 {
		t.Fatalf("ClearedColumns = %v, want [{note 1}] (row 2 must be idempotent no-rewrite)", c.ClearedColumns)
	}
	if len(captured) != 1 {
		t.Fatalf("commit count = %d, want 1", len(captured))
	}
	req := captured[0]
	if !req.TTLOrigin {
		t.Fatal("req.TTLOrigin = false, want true")
	}
	if req.FencePrecondition == nil || req.FencePrecondition.Token.Has() {
		t.Fatalf("req.FencePrecondition = %+v, want non-nil unbound precondition", req.FencePrecondition)
	}
	if req.MinCommitTime.IsSome() {
		t.Fatalf("req.MinCommitTime = %v, want None", req.MinCommitTime)
	}
	if c.DeletableUpTo.Before(due) {
		t.Fatalf("c.DeletableUpTo = %v, due = %v; want DeletableUpTo >= due", c.DeletableUpTo, due)
	}
	spy.mu.Lock()
	txAfter := len(spy.tenantTxs)
	spy.mu.Unlock()
	if txAfter != txBefore {
		t.Fatalf("tenant_stats recorded %d tx samples for table TTL, want 0", txAfter-txBefore)
	}

	// Re-running on already-cleared rows commits zero entries (idempotence).
	captured = nil
	out2, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{
		TableID: ttlTID,
		Tenant:  opt.Some(kt),
	})
	if err != nil {
		t.Fatal(err)
	}
	if c2, ok := out2.(TTLChunkCommitted); !ok || len(c2.Applied) != 0 || len(captured) != 0 {
		t.Fatalf("idempotent rerun = (%#v, %d commits), want empty commit", out2, len(captured))
	}

	// Non-tenant row TTL delete on idle shard sets TTLOrigin and leaves FencePrecondition nil.
	captured = nil
	outDel, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: delTID})
	if err != nil {
		t.Fatal(err)
	}
	if cDel, ok := outDel.(TTLChunkCommitted); !ok || cDel.DeletedRows != 1 {
		t.Fatalf("row TTL outcome = %#v, want DeletedRows=1", outDel)
	}
	if len(captured) != 1 || !captured[0].TTLOrigin || captured[0].FencePrecondition != nil {
		t.Fatalf("row TTL commit req = %+v, want TTLOrigin=true FencePrecondition=nil", captured)
	}
}

func ttlTS(t time.Time) string {
	return "TIMESTAMP '" + t.UTC().Format(time.RFC3339Nano) + "'"
}

func runTTLPass(t *testing.T, l *Processor, id ids.ObjectID, tn opt.Val[keyspace.Tenant]) (deleted, cleared int, next opt.Val[time.Time], usedIdx bool, chunks int) {
	t.Helper()
	coord := NewJobCoordinator(l)
	var after opt.Val[[]byte]
	for {
		out, err := coord.ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: id, Tenant: tn, AfterPK: after})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: %v", err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("outcome = %#v, want TTLChunkCommitted", out)
		}
		chunks++
		deleted += int(c.DeletedRows)
		for _, cc := range c.ClearedColumns {
			cleared += int(cc.Count)
		}
		usedIdx = usedIdx || c.UsedIndex
		if d, has := c.NextFutureDeadline.Get(); has {
			if prev, hasPrev := next.Get(); !hasPrev || d.Before(prev) {
				next = opt.Some(d)
			}
		}
		if c.ReachedEnd || !c.LastPK.IsSome() {
			return
		}
		after = c.LastPK
	}
}

func TestTTLChunkUpdatedRowReportsFutureDeadline(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	future := base.Add(24 * time.Hour)
	batch(t, l, step("CREATE TABLE upf (id INT64, a TIMESTAMP, b TIMESTAMP, x Nullable(STRING) TTL (a) SET NULL, y Nullable(STRING) TTL (b) SET NULL, PRIMARY KEY (id))"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO upf (id, a, b, x, y) VALUES (1, %s, %s, 'x', 'y')", ttlTS(base.Add(-time.Hour)), ttlTS(future))))
	_, cleared, next, usedIdx, _ := runTTLPass(t, l, tableIDOf(t, l, "upf"), opt.None[keyspace.Tenant]())
	if got, ok := next.Get(); cleared != 1 || usedIdx || !ok || !got.Equal(future) {
		t.Fatalf("cleared=%d usedIndex=%v next=%v, want 1, false, %v", cleared, usedIdx, next, future)
	}
}

func TestTTLChunkDependentsExistRowAndColumn(t *testing.T) {
	t.Run("column_ttl_unique", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l,
			step("CREATE TABLE par (id INT64, at TIMESTAMP, code Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id), UNIQUE (code))"),
			step("CREATE TABLE chi (id INT64, code Nullable(STRING), PRIMARY KEY (id), INDEX (code), LINK p (code) TO par (code) ENFORCED)"),
		)
		batch(t, l,
			step(fmt.Sprintf("INSERT INTO par (id, at, code) VALUES (1, %s, 'a'), (2, %s, 'b')", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))),
			step("INSERT INTO chi (id, code) VALUES (1, 'a')"),
		)
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "par")})
		c, ok := out.(TTLChunkCommitted)
		if err != nil || !ok {
			t.Fatalf("chunk = (%#v, %v), want TTLChunkCommitted", out, err)
		}
		if len(c.Applied) != 1 || len(c.Skipped) != 1 || c.Skipped[0].Reason != metrics.TableTTLSkipDependentsExist {
			t.Fatalf("applied=%d skipped=%+v, want 1 applied and 1 dependents_exist", len(c.Applied), c.Skipped)
		}
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO chi (id, code) VALUES (2, 'a')")}, nil, nil); err != nil {
			t.Fatalf("parent key 'a' was cleared despite ENFORCED link: %v", err)
		}
		rows := query(t, l, "SELECT id, code FROM par ORDER BY id").Rows
		if len(rows) != 2 || rows[0][1].AsString() != "a" || !rows[1][1].IsNull() {
			t.Fatalf("par rows = %v, want (1,'a'), (2,NULL)", rows)
		}
	})

	t.Run("row_ttl_enforced_link_rejected", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l,
			step("CREATE TABLE par (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at"),
		)
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("CREATE TABLE chi (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par ENFORCED)")}, nil, nil); err == nil {
			t.Fatal("expected ENFORCED link to row-TTL table to be rejected")
		}
		batch(t, l,
			step("CREATE TABLE par2 (id INT64, at TIMESTAMP, PRIMARY KEY (id))"),
			step("CREATE TABLE chi2 (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par2 ENFORCED)"),
		)
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("ALTER TABLE par2 SET ttl = at")}, nil, nil); err == nil {
			t.Fatal("expected ALTER TABLE SET ttl on ENFORCED link target to be rejected")
		}
	})
}

func TestTTLChunkIndexNextFutureAndMaskedRow(t *testing.T) {
	t.Run("masked_row_hides_next", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ud (id INT64, received_at TIMESTAMP, raw Nullable(STRING) TTL (received_at + 1d) SET NULL, PRIMARY KEY (id), INDEX (received_at)) SET ttl = received_at + 400d"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO ud (id, received_at, raw) VALUES (1, %s, 'a'), (2, %s, 'b')", ttlTS(base.Add(-48*time.Hour)), ttlTS(base))))
		id := tableIDOf(t, l, "ud")
		_, cleared, next, idx, _ := runTTLPass(t, l, id, opt.None[keyspace.Tenant]())
		if !idx {
			t.Fatal("expected index scan path")
		}
		if got, ok := next.Get(); !ok || !got.Equal(base.Add(24*time.Hour)) {
			t.Fatalf("cleared=%d idx=%v next=%v (offset %v), want base+24h", cleared, idx, next, got.Sub(base))
		}
		// Empty apply on already-masked row must still peek and find base+24h.
		_, cleared2, next2, idx2, _ := runTTLPass(t, l, id, opt.None[keyspace.Tenant]())
		if !idx2 || cleared2 != 0 {
			t.Fatalf("second pass cleared=%d idx=%v, want 0 and true", cleared2, idx2)
		}
		if got, ok := next2.Get(); !ok || !got.Equal(base.Add(24*time.Hour)) {
			t.Fatalf("second pass next=%v, want base+24h", next2)
		}
	})

	t.Run("two_index_far_row_ttl", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE two (id INT64, a TIMESTAMP, b TIMESTAMP, note STRING TTL (a) SET '', PRIMARY KEY (id), INDEX (a), INDEX (b)) SET ttl = b"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO two (id, a, b, note) VALUES (1, %s, %s, 'x'), (2, %s, %s, 'y')",
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(1000*time.Hour)),
			ttlTS(base.Add(time.Hour)), ttlTS(base.Add(2*time.Hour)))))
		_, cleared, next, idx, _ := runTTLPass(t, l, tableIDOf(t, l, "two"), opt.None[keyspace.Tenant]())
		if !idx || cleared != 1 {
			t.Fatalf("cleared=%d idx=%v, want 1 and true", cleared, idx)
		}
		if got, ok := next.Get(); !ok || !got.Equal(base.Add(time.Hour)) {
			t.Fatalf("next=%v (offset %v), want base+1h", next, got.Sub(base))
		}
	})
}

func TestTTLChunkReplacedBaseSamePass(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE rb (id INT64, at TIMESTAMP, trial_end TIMESTAMP, keep Nullable(INTERVAL) TTL (trial_end) SET 1d, PRIMARY KEY (id)) SET ttl = at + keep"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO rb (id, at, trial_end, keep) VALUES (1, %s, %s, NULL)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Minute)))))
	_, cleared, next1, _, _ := runTTLPass(t, l, tableIDOf(t, l, "rb"), opt.None[keyspace.Tenant]())
	if cleared != 1 {
		t.Fatalf("cleared = %d, want 1", cleared)
	}
	if next1.IsSome() {
		t.Fatalf("full-scan column TTL commit must not re-peek whole table, got %v", next1)
	}
	// The column TTL update wakes tablettl in production; the next chunked pass finds the new deadline.
	_, cleared2, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "rb"), opt.None[keyspace.Tenant]())
	if cleared2 != 0 {
		t.Fatalf("second pass cleared = %d, want 0", cleared2)
	}
	want := base.Add(23 * time.Hour)
	if got, ok := next.Get(); !ok || !got.Equal(want) {
		t.Fatalf("next = %v, want %v", next, want)
	}
}

func TestTTLChunkLargeReplacementAndSplitOutcome(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE lr (id INT64, exp TIMESTAMP, s STRING TTL (exp) SET '"+strings.Repeat("y", 500<<10)+"', PRIMARY KEY (id))"))
	vals := make([]string, 400)
	for i := range 400 {
		vals[i] = fmt.Sprintf("(%d, %s, 'a')", i, ttlTS(base.Add(-time.Hour)))
	}
	batch(t, l, step("INSERT INTO lr (id, exp, s) VALUES "+strings.Join(vals, ", ")))
	_, cleared, _, _, chunks := runTTLPass(t, l, tableIDOf(t, l, "lr"), opt.None[keyspace.Tenant]())
	if cleared != 400 || chunks < 2 {
		t.Fatalf("cleared=%d chunks=%d, want 400 across multiple chunks", cleared, chunks)
	}
}

func TestTTLChunkResumeOrder(t *testing.T) {
	for _, tc := range []struct {
		name, ddl, cols string
		reverseTS       bool
	}{
		{"or", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING TTL (e2) SET '', PRIMARY KEY (id), INDEX (exp), INDEX (e2)) SET ttl = exp", "id, exp, e2, pad", false},
		{"compositepk", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id, e2), INDEX (exp)) SET ttl = exp", "id, exp, e2, pad", false},
		{"interval", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id), INDEX (exp)) SET ttl = exp + 1s", "id, exp, e2, pad", false},
		{"pkrange", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (exp, id)) SET ttl = exp", "id, exp, e2, pad", false},
		{"unique_composite", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id), UNIQUE (exp, id)) SET ttl = exp", "id, exp, e2, pad", false},
		{"unique_reverse_pk", "CREATE TABLE q (id INT64, exp TIMESTAMP, pad STRING, PRIMARY KEY (id), UNIQUE (exp)) SET ttl = exp", "id, exp, pad", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			l := newEnv(t, true).start(t, clk)
			base := clk.WallNow().Time().Truncate(time.Microsecond)
			batch(t, l, step(tc.ddl))
			for i := 12; i > 0; i-- {
				var stmt string
				if tc.reverseTS {
					stmt = fmt.Sprintf("INSERT INTO q (%s) VALUES (%d, %s, '%s')", tc.cols, i, ttlTS(base.Add(-time.Duration(i)*time.Minute)), strings.Repeat("x", 900<<10))
				} else {
					stmt = fmt.Sprintf("INSERT INTO q (%s) VALUES (%d, %s, %s, '%s')", tc.cols, i, ttlTS(base.Add(-time.Hour+time.Duration(i%5)*time.Second)), ttlTS(base.Add(-time.Hour)), strings.Repeat("x", 900<<10))
				}
				if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step(stmt)}, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			d, _, next, _, chunks := runTTLPass(t, l, tableIDOf(t, l, "q"), opt.None[keyspace.Tenant]())
			if d != 12 {
				t.Fatalf("deleted %d of 12 in %d chunks (next=%v)", d, chunks, next)
			}
		})
	}
}

func TestTTLChunkPeekSkipsOverflow(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE pf (id INT64, exp TIMESTAMP, PRIMARY KEY (id), INDEX (exp)) SET ttl = exp + 30d"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO pf (id, exp) VALUES (1, TIMESTAMP '9999-12-31T00:00:00Z'), (2, %s)", ttlTS(base.Add(time.Hour)))))
	_, _, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "pf"), opt.None[keyspace.Tenant]())
	want := base.Add(time.Hour + 30*24*time.Hour)
	if got, ok := next.Get(); !ok || !got.Equal(want) {
		t.Fatalf("next = %v, want %v", next, want)
	}
}

func TestTTLChunkSharedDataDeltaAndDiskFullPolicy(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE sh (id INT64, exp TIMESTAMP, pad STRING, PRIMARY KEY (id)) SHARED SET ttl = exp"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO sh (id, exp, pad) VALUES (1, %s, '%s')", ttlTS(base.Add(-time.Hour)), strings.Repeat("s", 1024))))
	origAdj := l.adj
	var captured []commitrequest.Request
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			captured = append(captured, req)
			return origAdj.Commit(ctx, req)
		},
	}
	defer func() { l.adj = origAdj }()
	out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "sh")})
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := out.(TTLChunkCommitted); !ok || c.DeletedRows != 1 {
		t.Fatalf("out = %#v, want DeletedRows=1", out)
	}
	if len(captured) != 1 {
		t.Fatalf("captured commits = %d, want 1", len(captured))
	}
	if captured[0].SharedDataDelta >= 0 {
		t.Fatalf("SharedDataDelta = %d, want < 0 for deleted SHARED row", captured[0].SharedDataDelta)
	}
	if captured[0].DiskFullPolicy != commitrequest.DiskFullRejectClient {
		t.Fatalf("DiskFullPolicy = %v, want DiskFullRejectClient", captured[0].DiskFullPolicy)
	}
}

func TestTTLChunkTenantSkipNextDeadline(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE pol (tn tk_string, exp TIMESTAMP, PRIMARY KEY (tn)) TENANT KEY (tn)"),
		step("CREATE TABLE dep (tn tk_string, id INT64, PRIMARY KEY (id), LINK p (tn) TO pol) TENANT KEY (tn) SET ttl = p.exp"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	due := base.Add(6 * time.Hour)
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{
		step(fmt.Sprintf("INSERT INTO pol (tn, exp) VALUES ('t1', %s)", ttlTS(due))),
		step("INSERT INTO dep (tn, id) VALUES ('t1', 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, _, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "dep"), opt.Some(keyspaceTenantOf(tn)))
	if got, ok := next.Get(); !ok || !got.Equal(due) {
		t.Fatalf("tenant-skip next deadline = %v, want %v", next, due)
	}
}

type ttlWrapTxn struct {
	exec.Txn
	lookupRangeFn         func(lower, upper []byte, fn func(key, value []byte) error) error
	cursorFn              func() (txn.ReadCursor, error)
	putRowFn              func(key, value []byte, rows txn.Rows) error
	deleteRowFn           func(key []byte, rows txn.Rows) error
	remainingReadRecordFn func() int64
}

func (w *ttlWrapTxn) RemainingReadRecord() int64 {
	if w.remainingReadRecordFn != nil {
		return w.remainingReadRecordFn()
	}
	return w.Txn.RemainingReadRecord()
}

func (w *ttlWrapTxn) Cursor() (txn.ReadCursor, error) {
	if w.cursorFn != nil {
		return w.cursorFn()
	}
	return w.Txn.Cursor()
}

func (w *ttlWrapTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if w.lookupRangeFn != nil {
		return w.lookupRangeFn(lower, upper, fn)
	}
	return w.Txn.LookupRange(lower, upper, fn)
}

func (w *ttlWrapTxn) PutRow(key, value []byte, rows txn.Rows) error {
	if w.putRowFn != nil {
		return w.putRowFn(key, value, rows)
	}
	return w.Txn.PutRow(key, value, rows)
}

func (w *ttlWrapTxn) DeleteRow(key []byte, rows txn.Rows) error {
	if w.deleteRowFn != nil {
		return w.deleteRowFn(key, rows)
	}
	return w.Txn.DeleteRow(key, rows)
}

func TestTTLChunkTxTooLargeBreaksAndAfterPKAndPeekRealError(t *testing.T) {
	t.Run("tx_too_large_delete_and_update", func(t *testing.T) {
		if !exec.IsTTLChunkSplitErr(dberr.New(reasons.TxTooLarge, "tx too large")) {
			t.Fatal("TxTooLarge must be a split error")
		}
		if !exec.IsTTLChunkSplitErr(dberr.New(reasons.SizeLimitExceeded, "oom", dberr.Field(reasons.MetadataLimit, "statement_memory"))) {
			t.Fatal("statement_memory must be a split error")
		}
		if exec.IsTTLChunkSplitErr(dberr.New(reasons.SizeLimitExceeded, "sd", dberr.Field(reasons.MetadataLimit, "shared_data_size"))) {
			t.Fatal("shared_data_size must not be a split error")
		}
		for _, tc := range []struct {
			name string
			ddl  string
			ins  string
		}{
			{
				name: "delete",
				ddl:  "CREATE TABLE d (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp",
				ins:  "INSERT INTO d (id, exp) VALUES (1, %s), (2, %s)",
			},
			{
				name: "update",
				ddl:  "CREATE TABLE d (id INT64, exp TIMESTAMP, pad STRING TTL (exp) SET 'cleared', PRIMARY KEY (id))",
				ins:  "INSERT INTO d (id, exp, pad) VALUES (1, %s, 'a'), (2, %s, 'b')",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				l := newEnv(t, true).start(t, clk)
				base := clk.WallNow().Time().Truncate(time.Microsecond)
				batch(t, l, step(tc.ddl))
				batch(t, l, step(fmt.Sprintf(tc.ins, ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
				tid := tableIDOf(t, l, "d")
				s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
				if err != nil {
					t.Fatal(err)
				}
				tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
				defer func() { _ = tx.Close() }()
				d, _, err := tx.Catalog().Descriptor(tid)
				if err != nil {
					t.Fatal(err)
				}
				sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "d", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
				if err != nil {
					t.Fatal(err)
				}
				writes := 0
				wt := &ttlWrapTxn{Txn: tx}
				if tc.name == "delete" {
					wt.deleteRowFn = func(key []byte, rows txn.Rows) error {
						writes++
						if writes == 2 {
							return dberr.New(reasons.TxTooLarge, "tx too large")
						}
						return tx.DeleteRow(key, rows)
					}
				} else {
					wt.putRowFn = func(key, value []byte, rows txn.Rows) error {
						writes++
						if writes == 2 {
							return dberr.New(reasons.TxTooLarge, "tx too large")
						}
						return tx.PutRow(key, value, rows)
					}
				}
				res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
				if err != nil || res.ReachedEnd || len(res.Applied) != 1 || writes != 2 {
					t.Fatalf("%s TX_TOO_LARGE break = (%+v, writes=%d, %v), want 1 applied and ReachedEnd=false", tc.name, res, writes, err)
				}
			})
		}
	})

	t.Run("after_pk_seeks_past_last_key", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ap (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO ap (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "ap")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		tbl := d.(*catalog.Table)
		span, err := tablekey.TableRowSpan(tid, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		var firstKey []byte
		if err := tx.LookupRange(span.Start, span.End, func(k, _ []byte) error {
			firstKey = bytes.Clone(k)
			return errors.New("stop")
		}); err == nil || firstKey == nil {
			t.Fatalf("expected first key, err=%v", err)
		}
		_, _, pkBytes, err := tablekey.DecodeTableRowPrefix(firstKey, tbl.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "ap", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid, AfterPK: opt.Some(pkBytes)})
		if err != nil {
			t.Fatal(err)
		}
		var gotLower []byte
		wt := &ttlWrapTxn{Txn: tx, lookupRangeFn: func(lower, upper []byte, fn func(key, value []byte) error) error {
			gotLower = bytes.Clone(lower)
			return tx.LookupRange(lower, upper, fn)
		}}
		if _, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts); err != nil {
			t.Fatal(err)
		}
		if bytes.Compare(gotLower, firstKey) <= 0 {
			t.Fatalf("LookupRange lower=%x <= lastKey=%x, expected KeyAfter(lastKey)", gotLower, firstKey)
		}
	})

	t.Run("peek_scan_returns_real_error", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pr (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pr (id, exp) VALUES (1, %s)", ttlTS(base.Add(time.Hour)))))
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		parsed, perr := syntax.Parse("SELECT (exp) FROM public.pr")
		if perr != nil {
			t.Fatal(perr)
		}
		cat := bind.Catalog{Uses: tx.Catalog(), Reads: tx.Catalog(), Snapshot: tx.Catalog()}
		bound, err := bind.Bind(parsed, cat, bind.Request{Scope: bind.ScopeOf(tenant.Key{})})
		if err != nil {
			t.Fatal(err)
		}
		sp := plan.Build(bound.Statement).(*plan.Select)
		sentinel := errors.New("real io error")
		wt := &ttlWrapTxn{Txn: tx, cursorFn: func() (txn.ReadCursor, error) {
			return nil, sentinel
		}}
		if _, err := exec.EvalTTLFutureDeadlineScan(wt, tx.Account().Statement(), sp, nil, l.lead, base); !errors.Is(err, sentinel) {
			t.Fatalf("EvalTTLFutureDeadlineScan err = %v, want %v", err, sentinel)
		}
	})
}

func ttlBulkInsert(t *testing.T, l *Processor, table string, n int, row func(i int) string) {
	t.Helper()
	for from := 0; from < n; from += 1000 {
		var v []string
		for i := from; i < min(n, from+1000); i++ {
			v = append(v, row(i))
		}
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO " + table + " VALUES " + strings.Join(v, ", "))}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
}

func ttlTestUUID(p, i int) string { return fmt.Sprintf("%08x-0000-4000-8000-%012x", p, i) }

func TestTTLChunkLinkReadRecord(t *testing.T) {
	for _, n := range []int{5000, 45000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			l := newEnv(t, true).start(t, clk)
			base := clk.WallNow().Time().Truncate(time.Microsecond)
			batch(t, l,
				step("CREATE TABLE tgt (id STRING, exp TIMESTAMP, PRIMARY KEY (id))"),
				step("CREATE TABLE src (id STRING, tid STRING, PRIMARY KEY (id), LINK p (tid) TO tgt) SET ttl = p.exp"))
			ttlBulkInsert(t, l, "tgt (id, exp)", n, func(i int) string {
				return fmt.Sprintf("('%s', %s)", ttlTestUUID(1, i), ttlTS(base.Add(-time.Hour)))
			})
			ttlBulkInsert(t, l, "src (id, tid)", n, func(i int) string {
				return fmt.Sprintf("('%s', '%s')", ttlTestUUID(2, i), ttlTestUUID(1, i))
			})
			deleted, _, _, _, chunks := runTTLPass(t, l, tableIDOf(t, l, "src"), opt.None[keyspace.Tenant]())
			if deleted != n {
				t.Fatalf("n=%d: deleted=%d in %d chunks, want %d", n, deleted, chunks, n)
			}
			if n == 45000 && chunks < 2 {
				t.Fatalf("n=%d: expected multiple chunks under read-record budget, got %d", n, chunks)
			}
		})
	}
}

func TestTTLChunkPeekReadRecord(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	const n = 60000
	batch(t, l,
		step("CREATE TABLE tgt (id STRING, exp TIMESTAMP, PRIMARY KEY (id))"),
		step("CREATE TABLE src (id STRING, tid STRING, pad STRING, note STRING TTL (p.exp) SET '', PRIMARY KEY (id), LINK p (tid) TO tgt)"))
	ttlBulkInsert(t, l, "tgt (id, exp)", n, func(i int) string {
		d := base.Add(time.Hour)
		if i == n-1 {
			d = base.Add(-time.Hour)
		}
		return fmt.Sprintf("('%s', %s)", ttlTestUUID(1, i), ttlTS(d))
	})
	pad := strings.Repeat("p", 400)
	ttlBulkInsert(t, l, "src (id, tid, pad, note)", n, func(i int) string {
		return fmt.Sprintf("('%s', '%s', '%s', 'x')", ttlTestUUID(2, i), ttlTestUUID(1, i), pad)
	})
	var after opt.Val[[]byte]
	var cleared uint64
	for chunk := 1; ; chunk++ {
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "src"), AfterPK: after})
		if err != nil {
			t.Fatalf("chunk %d: err=%v", chunk, err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("chunk %d: %#v", chunk, out)
		}
		for _, cc := range c.ClearedColumns {
			cleared += cc.Count
		}
		if c.ReachedEnd {
			if cleared != 1 {
				t.Fatalf("cleared = %d, want 1", cleared)
			}
			return
		}
		after = c.LastPK
	}
}

func TestTTLChunkDeletedRowNoFutureDeadline(t *testing.T) {
	t.Run("deleted_row_omits_future_column_deadline", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ses (id INT64, at TIMESTAMP, expires TIMESTAMP, raw Nullable(STRING) TTL (at + 1d) SET NULL, PRIMARY KEY (id)) SET ttl = expires"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO ses (id, at, expires, raw) VALUES (1, %s, %s, 'a')", ttlTS(base), ttlTS(base.Add(-time.Minute)))))
		d, _, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "ses"), opt.None[keyspace.Tenant]())
		if d != 1 || next.IsSome() {
			t.Fatalf("deleted=%d next=%v on an empty table, want none", d, next)
		}
	})

	t.Run("skipped_row_keeps_future_column_deadline", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		future := base.Add(24 * time.Hour)
		batch(t, l, step("CREATE TABLE skf (id INT64, at TIMESTAMP, bad TIMESTAMP, raw Nullable(STRING) TTL (at + 1d) SET NULL, PRIMARY KEY (id)) SET ttl = bad + 1000d"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO skf (id, at, bad, raw) VALUES (1, %s, TIMESTAMP '9999-12-31T00:00:00Z', 'a')", ttlTS(base))))
		d, _, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "skf"), opt.None[keyspace.Tenant]())
		if got, ok := next.Get(); d != 0 || !ok || !got.Equal(future) {
			t.Fatalf("deleted=%d next=%v, want 0 and %v", d, next, future)
		}
	})
}

func TestTTLChunkSkipNotCountedTwice(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	cols, idx := "", ""
	for i := range 8 {
		cols += fmt.Sprintf("c%d Nullable(INT64), ", i)
		idx += fmt.Sprintf(", INDEX (c%d)", i)
	}
	batch(t, l, step("CREATE TABLE dbl (id INT64, exp TIMESTAMP, keep BOOL, "+cols+"pad STRING, note STRING TTL (exp) SET '', PRIMARY KEY (id)"+idx+", CHECK (keep OR note <> ''))"))
	big := strings.Repeat("x", 920<<10)
	for i := 1; i <= 5; i++ {
		pad, keep := big, "true"
		if i == 4 {
			pad, keep = "", "false"
		}
		batch(t, l, step(fmt.Sprintf("INSERT INTO dbl (id, exp, keep, pad, note) VALUES (%d, %s, %s, '%s', 'n')", i, ttlTS(base.Add(-time.Hour)), keep, pad)))
	}
	var after opt.Val[[]byte]
	skips, chunks := 0, 0
	for {
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "dbl"), AfterPK: after})
		c, ok := out.(TTLChunkCommitted)
		if err != nil || !ok {
			t.Fatalf("%#v %v", out, err)
		}
		chunks++
		for _, s := range c.Skipped {
			if s.Reason == metrics.TableTTLSkipCheckViolation {
				skips++
			}
		}
		if c.ReachedEnd {
			break
		}
		after = c.LastPK
	}
	if skips != 1 || chunks < 2 {
		t.Fatalf("skips=%d chunks=%d, want 1 skip across >= 2 chunks", skips, chunks)
	}
}

func TestTTLChunkExternalCellEstDeltaAndReadBudget(t *testing.T) {
	estDelta := func(t *testing.T, set string, growth int64) {
		t.Helper()
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		due := base.Add(-time.Hour)
		batch(t, l, step("CREATE TABLE ttl_est (id INT64, exp TIMESTAMP, big BYTES, note STRING TTL (exp) SET '"+set+"', PRIMARY KEY (id))"))
		big := types.BytesValue(string(bytes.Repeat([]byte("e"), 20<<10)))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO ttl_est (id, exp, big, note) VALUES (1, "+ttlTS(due)+", $p1, 'a')", big),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		tid := tableIDOf(t, l, "ttl_est")
		countedRowSize := func() (size int64) {
			t.Helper()
			s, err := l.confirmedSnapshot(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			span, err := tablekey.TableRowSpan(tid, keyspace.NoTenant().Scope())
			if err != nil {
				t.Fatal(err)
			}
			var count int
			if err := s.Scan(span.Start, span.End, func(k, v []byte) error {
				size = rowvalue.CountedSize(k, v)
				count++
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("row count = %d, want 1", count)
			}
			return size
		}
		before := countedRowSize()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("outcome = %#v, want TTLChunkCommitted", out)
		}
		after := countedRowSize()
		if after-before != growth {
			t.Fatalf("stored counted row growth = %d (before=%d after=%d), want %d", after-before, before, after, growth)
		}
		if len(c.Applied) != 1 || c.Applied[0].Deleted {
			t.Fatalf("applied = %+v, want 1 non-delete update", c.Applied)
		}
		if got := c.Applied[0].EstDelta; got != growth {
			t.Fatalf("EstDelta got %d want %d (before=%d after=%d)", got, growth, before, after)
		}
	}
	t.Run("est_delta_untouched_external_cell", func(t *testing.T) {
		estDelta(t, "after-much-longer", 16)
	})
	t.Run("est_delta_one_byte_growth", func(t *testing.T) {
		estDelta(t, "ab", 1)
	})

	t.Run("read_budget_external_cells", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		due := base.Add(-time.Hour)
		batch(t, l, step("CREATE TABLE ttl_rb (id INT64, exp TIMESTAMP, body BYTES, PRIMARY KEY (id)) SET ttl = exp"))
		big1M := types.BytesValue(string(bytes.Repeat([]byte("m"), 1<<20)))
		for i := int64(1); i <= 8; i++ {
			if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
				step("INSERT INTO ttl_rb (id, exp, body) VALUES ($p1, "+ttlTS(due)+", $p2)", i64(i), big1M),
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "ttl_rb")})
		if err != nil {
			t.Fatal(err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("outcome = %#v, want TTLChunkCommitted", out)
		}
		if c.DeletedRows != 3 || c.ReachedEnd || !c.LastPK.IsSome() {
			t.Fatalf("TTL chunk with 8 x 1 MiB rows = (deleted=%d reachedEnd=%t lastPK=%t), want (3, false, true)", c.DeletedRows, c.ReachedEnd, c.LastPK.IsSome())
		}
	})
}

func TestTTLChunkNeedOfWriteColumns(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l,
		step("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE nd (id INT64, rowexp TIMESTAMP, colexp TIMESTAMP, ix INT64, uq STRING, pid INT64, keepme STRING, note STRING TTL (colexp) SET '', up STRING AS (note || '!') STORED, PRIMARY KEY (id), INDEX (ix), INDEX (pid), UNIQUE (uq), LINK l (pid) TO p ENFORCED) SET ttl = rowexp"))
	past, far := ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour))
	batch(t, l, step("INSERT INTO p (id) VALUES (1), (2)"),
		step(fmt.Sprintf("INSERT INTO nd (id, rowexp, colexp, ix, uq, pid, keepme, note) VALUES (1, %s, %s, 7, 'u1', 1, 'k1', 'n1'), (2, %s, %s, 7, 'u2', 2, 'k2', 'n2')", past, far, far, past)))
	d, c, _, _, _ := runTTLPass(t, l, tableIDOf(t, l, "nd"), opt.None[keyspace.Tenant]())
	if d != 1 || c != 1 {
		t.Fatalf("deleted=%d cleared=%d", d, c)
	}
	rows := query(t, l, "SELECT id, ix, uq, pid, keepme, note, up FROM nd WHERE ix = 7").Rows
	if len(rows) != 1 || rows[0][2].AsString() != "u2" || rows[0][4].AsString() != "k2" || rows[0][5].AsString() != "" || rows[0][6].AsString() != "!" {
		t.Fatalf("rows=%v", rows)
	}
	if n := len(query(t, l, "SELECT id FROM nd WHERE uq = 'u2'").Rows); n != 1 {
		t.Fatalf("unique u2 finds %d", n)
	}
	// The key, the unique entry, and the link of row 1 are gone.
	batch(t, l, step("DELETE FROM p WHERE id = 1"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO nd (id, rowexp, colexp, ix, uq, pid, keepme, note) VALUES (3, %s, %s, 8, 'u1', 2, 'k', 'n')", far, far)))
}

func TestTTLChunkSharedDataSizeOutcomeFields(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	past := base.Add(-2 * time.Hour)
	future := base.Add(3 * time.Hour)
	batch(t, l, step("CREATE TABLE sdf (id INT64, exp TIMESTAMP, keep BOOL, note STRING TTL (exp) SET 'expanded', PRIMARY KEY (id), CHECK (keep OR note <> 'expanded')) SHARED"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO sdf (id, exp, keep, note) VALUES (1, %s, false, 'a'), (2, %s, true, 'b'), (3, %s, true, 'c')",
		ttlTS(past), ttlTS(past), ttlTS(future))))
	origAdj := l.adj
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, dberr.New(reasons.SizeLimitExceeded, "shared data size exceeded", dberr.Field(reasons.MetadataLimit, "shared_data_size"))
		},
	}
	defer func() { l.adj = origAdj }()
	out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "sdf")})
	if err != nil {
		t.Fatalf("ExecuteTTLChunk: %v", err)
	}
	sd, ok := out.(TTLChunkSharedDataSize)
	if !ok {
		t.Fatalf("out = %#v, want TTLChunkSharedDataSize", out)
	}
	if len(sd.Applied) != 1 || len(sd.Skipped) != 1 || sd.Skipped[0].Reason != metrics.TableTTLSkipCheckViolation {
		t.Fatalf("sd = %+v, want 1 applied and 1 check_violation skip", sd)
	}
	if got, ok := sd.OldestOverdue.Get(); !ok || !got.Equal(past) {
		t.Fatalf("OldestOverdue = %v, want %v", sd.OldestOverdue, past)
	}
	if got, ok := sd.NextFutureDeadline.Get(); !ok || !got.Equal(future) {
		t.Fatalf("NextFutureDeadline = %v, want %v", sd.NextFutureDeadline, future)
	}
}

func TestTTLChunkBufferFullOutcomeFields(t *testing.T) {
	t.Run("preserves_skipped_overdue_and_index_peek_future_deadline", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			reason reasons.Error
		}{
			{name: "buffer_full", reason: reasons.BufferFull},
			{name: "tenant_quota_exceeded", reason: reasons.TenantQuotaExceeded},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				l := newEnv(t, true).start(t, clk)
				base := clk.WallNow().Time().Truncate(time.Microsecond)
				olderPast := base.Add(-3 * time.Hour)
				past := base.Add(-time.Hour)
				future := base.Add(3 * time.Hour)
				batch(t, l, step("CREATE TABLE bff (id INT64, exp TIMESTAMP, keep BOOL, note STRING TTL (exp) SET 'expanded', PRIMARY KEY (id), INDEX (exp), CHECK (keep OR note <> 'expanded'))"))
				batch(t, l, step(fmt.Sprintf("INSERT INTO bff (id, exp, keep, note) VALUES (1, %s, false, 'a'), (2, %s, true, 'b'), (3, %s, true, 'c'), (4, %s, true, 'd')",
					ttlTS(olderPast), ttlTS(past), ttlTS(past), ttlTS(future))))
				origAdj := l.adj
				l.adj = &dmlCaptureAdjudicator{
					Adjudicator: origAdj,
					commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
						return commitrequest.Answer{}, dberr.New(tc.reason, "queue full", dberr.Field(reasons.MetadataObjectName, "public.q"))
					},
				}
				defer func() { l.adj = origAdj }()
				var snapCalls int
				origCoord := l.sharedRefs
				l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
					Role:      sharedrefs.SingleShard(),
					Snapshots: l.snapshots,
					Catalogs:  l.catalogs,
					Now:       l.now,
					MonoNow:   l.monoNow,
					ReadLSN:   l.readLSN,
					ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
						snapCalls++
						return l.confirmedSnapshot(ctx, minLSN)
					},
					SnapshotAt:        l.snapshot,
					CatchUpCatalog:    l.router.CatchUpCatalog,
					MinCatalogVersion: minCatalogVersion,
				})
				defer func() { l.sharedRefs = origCoord }()
				out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "bff")})
				if err != nil {
					t.Fatalf("ExecuteTTLChunk: %v", err)
				}
				bf, ok := out.(TTLChunkBufferFull)
				if !ok {
					t.Fatalf("out = %#v, want TTLChunkBufferFull", out)
				}
				if snapCalls != 2 {
					t.Fatalf("snapCalls = %d, want 2 (index peek must run after reject)", snapCalls)
				}
				if len(bf.AppliedPKs) != 2 || len(bf.Skipped) != 1 || bf.Skipped[0].Reason != metrics.TableTTLSkipCheckViolation {
					t.Fatalf("bf = %+v, want 2 applied PKs and 1 check_violation skip", bf)
				}
				if got, ok := bf.OldestOverdue.Get(); !ok || !got.Equal(olderPast) {
					t.Fatalf("OldestOverdue = %v, want %v", bf.OldestOverdue, olderPast)
				}
				if got, ok := bf.NextFutureDeadline.Get(); !ok || !got.Equal(future) {
					t.Fatalf("NextFutureDeadline = %v, want %v", bf.NextFutureDeadline, future)
				}
			})
		}
	})

	t.Run("index_peek_conflict_is_returned", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE bfc (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id), INDEX (exp))"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO bfc (id, exp, note) VALUES (1, %s, 'a'), (2, %s, 'b')",
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.BufferFull, "queue full", dberr.Field(reasons.MetadataObjectName, "public.q"))
			},
		}
		defer func() { l.adj = origAdj }()
		var snapCalls int
		origCoord := l.sharedRefs
		l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: l.snapshots,
			Catalogs:  l.catalogs,
			Now:       l.now,
			MonoNow:   l.monoNow,
			ReadLSN:   l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				snapCalls++
				if snapCalls == 2 {
					return nil, dberr.New(reasons.TxConflict, "conflict")
				}
				return l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        l.snapshot,
			CatchUpCatalog:    l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { l.sharedRefs = origCoord }()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "bfc")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk err = %v", err)
		}
		if _, ok := out.(TTLChunkConflict); !ok {
			t.Fatalf("out = %#v, want TTLChunkConflict when post-BUFFER_FULL peek hits conflict", out)
		}
	})

	t.Run("index_peek_fatal_error_is_returned", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE bfp (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id), INDEX (exp))"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO bfp (id, exp, note) VALUES (1, %s, 'a'), (2, %s, 'b')",
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.BufferFull, "queue full", dberr.Field(reasons.MetadataObjectName, "public.q"))
			},
		}
		defer func() { l.adj = origAdj }()
		sentinel := errors.New("buffer full peek snapshot failed")
		var snapCalls int
		origCoord := l.sharedRefs
		l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: l.snapshots,
			Catalogs:  l.catalogs,
			Now:       l.now,
			MonoNow:   l.monoNow,
			ReadLSN:   l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				snapCalls++
				if snapCalls == 2 {
					return nil, sentinel
				}
				return l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        l.snapshot,
			CatchUpCatalog:    l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { l.sharedRefs = origCoord }()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "bfp")})
		if !errors.Is(err, sentinel) {
			t.Fatalf("ExecuteTTLChunk = (%#v, %v), want error %v", out, err, sentinel)
		}
	})
}

func TestTTLChunkScanSplitMetadataAndMaxScanRows(t *testing.T) {
	t.Run("exec_scan_split_err_and_max_scan_rows", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE sc (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO sc (id, exp) VALUES (1, %s), (2, %s), (3, %s)",
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "sc")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		tbl := d.(*catalog.Table)

		// MaxScanRows=2 stops after 2 rows with ReachedEnd=false.
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "sc", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid, MaxScanRows: opt.Some(2)})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.ExecuteTTLChunk(tx, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 2 || !res.LastPK.IsSome() {
			t.Fatalf("MaxScanRows=2 res = (%+v, %v), want 2 applied and ReachedEnd=false", res, err)
		}

		// Phase 1 replacement estimate stops before scanning row 3 when MaxWriteBytes is small.
		batch(t, l, step("CREATE TABLE est (id INT64, exp TIMESTAMP, s STRING TTL (exp) SET '"+strings.Repeat("y", 4096)+"', PRIMARY KEY (id))"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO est (id, exp, s) VALUES (1, %s, 'a'), (2, %s, 'b'), (3, %s, 'c')",
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		sEst2, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		txEst2 := l.newTxWithShared(sEst2, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = txEst2.Close() }()
		estID := tableIDOf(t, l, "est")
		estDesc, _, err := txEst2.Catalog().Descriptor(estID)
		if err != nil {
			t.Fatal(err)
		}
		estSel, estUpd, estOpts, err := buildTTLPlans(txEst2, sEst2.Scan, estDesc.(*catalog.Table), "public", "est", tenant.Key{}, base, base, TTLChunkRequest{TableID: estID})
		if err != nil {
			t.Fatal(err)
		}
		estOpts.MaxWriteBytes = 5000
		estGets := 0
		estTxn := &ttlGetWrapTxn{
			Txn: txEst2,
			getFn: func(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
				estGets++
				return txEst2.Get(src, key)
			},
		}
		estRes, err := exec.ExecuteTTLChunk(estTxn, txEst2.Account().Statement(), estSel, nil, estUpd, l.lead, estOpts)
		if err != nil || estRes.ReachedEnd || len(estRes.Applied) != 1 || estGets != 2 {
			t.Fatalf("estOpts.MaxWriteBytes=5000 res = (%+v, gets=%d, %v), want 1 applied, 2 gets, and ReachedEnd=false", estRes, estGets, err)
		}

		// Phase 1 TX_TOO_LARGE on row 0 vs row 1 reports exact VisitedRows and FailedPK.
		for _, failAt := range []int{1, 2} {
			s2, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			tx2 := l.newTxWithShared(s2, nil, newRequest(t.Context(), tenant.Key{}))
			sel2, upd2, opts2, err := buildTTLPlans(tx2, s2.Scan, tbl, "public", "sc", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
			if err != nil {
				_ = tx2.Close()
				t.Fatal(err)
			}
			gets := 0
			wt := &ttlWrapTxn{Txn: &ttlGetWrapTxn{
				Txn: tx2,
				getFn: func(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
					gets++
					if gets == failAt {
						return nil, false, dberr.New(reasons.TxTooLarge, "read record exceeded")
					}
					return tx2.Get(src, key)
				},
			}}
			res2, err := exec.ExecuteTTLChunk(wt, tx2.Account().Statement(), sel2, nil, upd2, l.lead, opts2)
			_ = tx2.Close()
			if !exec.IsTTLChunkSplitErr(err) {
				t.Fatalf("failAt=%d: err=%v, want split error", failAt, err)
			}
			if res2.VisitedRows != failAt-1 || !res2.FailedPK.IsSome() {
				t.Fatalf("failAt=%d: res=%+v, want VisitedRows=%d and FailedPK set", failAt, res2, failAt-1)
			}
		}
	})

	t.Run("coordinator_returns_too_large_on_read_record", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		const (
			numLinks = 64
			numHops  = 10
		)
		batch(t, l, step("CREATE TABLE seed (id INT64, s STRING, PRIMARY KEY (id))"))
		batch(t, l, step("INSERT INTO seed (id, s) VALUES (1, 'a')"))
		for range 11 {
			batch(t, l, step("UPDATE seed SET s = s || s WHERE id = 1"))
		}
		batch(t, l, step("UPDATE seed SET s = s || SUBSTRING(s, 1, 1900) WHERE id = 1"))
		// Build a 10-hop chain h0 -> h1 -> ... -> h9 (h9 holds exp).
		batch(t, l, step(fmt.Sprintf("CREATE TABLE h%d (k STRING, exp Nullable(TIMESTAMP), PRIMARY KEY (k))", numHops-1)))
		for j := numHops - 2; j >= 0; j-- {
			batch(t, l, step(fmt.Sprintf("CREATE TABLE h%d (k STRING, PRIMARY KEY (k), LINK n (k) TO h%d)", j, j+1)))
		}
		for i := range numLinks {
			expVal := "NULL"
			if i == numLinks-1 {
				expVal = ttlTS(base.Add(-time.Hour))
			}
			batch(t, l, step(fmt.Sprintf("INSERT INTO h%d (k, exp) SELECT '1-%02d-' || s, %s FROM seed UNION ALL SELECT '2-%02d-' || s, %s FROM seed", numHops-1, i, expVal, i, expVal)))
		}
		for j := numHops - 2; j >= 0; j-- {
			var ins []Step
			for i := range numLinks {
				ins = append(ins, step(fmt.Sprintf("INSERT INTO h%d (k) SELECT '1-%02d-' || s FROM seed UNION ALL SELECT '2-%02d-' || s FROM seed", j, i, i)))
			}
			batch(t, l, ins...)
		}
		hopPath := strings.Repeat(".n", numHops-1) + ".exp"
		var cols, links, exprs, colNames, r1Vals, r2Vals []string
		for i := range numLinks {
			col := fmt.Sprintf("k%d", i)
			cols = append(cols, col+" STRING")
			colNames = append(colNames, col)
			links = append(links, fmt.Sprintf("LINK l%d (%s) TO h0", i, col))
			exprs = append(exprs, fmt.Sprintf("l%d%s", i, hopPath))
			r1Vals = append(r1Vals, fmt.Sprintf("'1-%02d-' || s", i))
			r2Vals = append(r2Vals, fmt.Sprintf("'2-%02d-' || s", i))
		}
		batch(t, l, step("CREATE TABLE rsrc (id INT64, "+strings.Join(cols, ", ")+", PRIMARY KEY (id), "+strings.Join(links, ", ")+") SET ttl = COALESCE("+strings.Join(exprs, ", ")+")"))
		batch(t, l, step("INSERT INTO rsrc (id, "+strings.Join(colNames, ", ")+") SELECT 1, "+strings.Join(r1Vals, ", ")+" FROM seed UNION ALL SELECT 2, "+strings.Join(r2Vals, ", ")+" FROM seed"))
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "rsrc")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: err=%v, want TTLChunkTooLarge outcome", err)
		}
		tl, ok := out.(TTLChunkTooLarge)
		if !ok || tl.ScannedRows != 0 || !tl.FailedPK.IsSome() {
			t.Fatalf("out = %#v, want TTLChunkTooLarge with ScannedRows=0 and FailedPK set", out)
		}
	})

	t.Run("coordinator_clears_failed_pk_when_visited_rows_nonzero", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		const (
			numLinks = 32
			numHops  = 10
		)
		batch(t, l, step("CREATE TABLE seed2 (id INT64, s STRING, PRIMARY KEY (id))"))
		batch(t, l, step("INSERT INTO seed2 (id, s) VALUES (1, 'a')"))
		for range 11 {
			batch(t, l, step("UPDATE seed2 SET s = s || s WHERE id = 1"))
		}
		batch(t, l, step("UPDATE seed2 SET s = s || SUBSTRING(s, 1, 1900) WHERE id = 1"))
		batch(t, l, step(fmt.Sprintf("CREATE TABLE g%d (k STRING, exp Nullable(TIMESTAMP), PRIMARY KEY (k))", numHops-1)))
		for j := numHops - 2; j >= 0; j-- {
			batch(t, l, step(fmt.Sprintf("CREATE TABLE g%d (k STRING, PRIMARY KEY (k), LINK n (k) TO g%d)", j, j+1)))
		}
		for i := range numLinks {
			expVal := "NULL"
			if i == numLinks-1 {
				expVal = ttlTS(base.Add(-time.Hour))
			}
			batch(t, l, step(fmt.Sprintf("INSERT INTO g%d (k, exp) SELECT '1-%02d-' || s, %s FROM seed2 UNION ALL SELECT '2-%02d-' || s, %s FROM seed2", numHops-1, i, expVal, i, expVal)))
		}
		for j := numHops - 2; j >= 0; j-- {
			var ins []Step
			for i := range numLinks {
				ins = append(ins, step(fmt.Sprintf("INSERT INTO g%d (k) SELECT '1-%02d-' || s FROM seed2 UNION ALL SELECT '2-%02d-' || s FROM seed2", j, i, i)))
			}
			batch(t, l, ins...)
		}
		hopPath := strings.Repeat(".n", numHops-1) + ".exp"
		var cols, links, exprs, colNames, r1Vals, r2Vals []string
		for i := range numLinks {
			col := fmt.Sprintf("k%d", i)
			cols = append(cols, col+" STRING")
			colNames = append(colNames, col)
			links = append(links, fmt.Sprintf("LINK l%d (%s) TO g0", i, col))
			exprs = append(exprs, fmt.Sprintf("l%d%s", i, hopPath))
			r1Vals = append(r1Vals, fmt.Sprintf("'1-%02d-' || s", i))
			r2Vals = append(r2Vals, fmt.Sprintf("'2-%02d-' || s", i))
		}
		batch(t, l, step("CREATE TABLE rsrc2 (id INT64, "+strings.Join(cols, ", ")+", PRIMARY KEY (id), "+strings.Join(links, ", ")+") SET ttl = COALESCE("+strings.Join(exprs, ", ")+")"))
		batch(t, l, step("INSERT INTO rsrc2 (id, "+strings.Join(colNames, ", ")+") SELECT 1, "+strings.Join(r1Vals, ", ")+" FROM seed2 UNION ALL SELECT 2, "+strings.Join(r2Vals, ", ")+" FROM seed2"))
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "rsrc2")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: err=%v, want TTLChunkTooLarge outcome", err)
		}
		tl, ok := out.(TTLChunkTooLarge)
		if !ok || tl.ScannedRows != 1 || tl.FailedPK.IsSome() {
			t.Fatalf("out = %#v, want TTLChunkTooLarge with ScannedRows=1 and FailedPK absent", out)
		}
	})
}

func TestTTLChunkFirstRowPhase2SplitErrReportsFailedPK(t *testing.T) {
	t.Run("first_delete_returns_failed_pk", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE p2d (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO p2d (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "p2d")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2d", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		wt := &ttlWrapTxn{Txn: tx, deleteRowFn: func([]byte, txn.Rows) error {
			return dberr.New(reasons.TxTooLarge, "tx too large")
		}}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if !exec.IsTTLChunkSplitErr(err) {
			t.Fatalf("err=%v, want split error", err)
		}
		if res.VisitedRows != 0 || !res.FailedPK.IsSome() {
			t.Fatalf("res = %+v, want VisitedRows=0 and FailedPK set", res)
		}
	})

	t.Run("first_applicable_after_unchanged_reports_visited_before", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE p2u (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO p2u (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "p2u")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2u", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		wt := &ttlWrapTxn{Txn: tx, deleteRowFn: func([]byte, txn.Rows) error {
			return dberr.New(reasons.SizeLimitExceeded, "oom", dberr.Field(reasons.MetadataLimit, "statement_memory"))
		}}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if !exec.IsTTLChunkSplitErr(err) {
			t.Fatalf("err=%v, want split error", err)
		}
		if res.VisitedRows != 1 || !res.FailedPK.IsSome() {
			t.Fatalf("res = %+v, want VisitedRows=1 and FailedPK set", res)
		}
	})

	t.Run("first_update_returns_failed_pk", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE p2c (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id))"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO p2c (id, exp, note) VALUES (1, %s, 'x'), (2, %s, 'y')", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "p2c")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2c", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid, MaxScanRows: opt.Some(1)})
		if err != nil {
			t.Fatal(err)
		}
		wt := &ttlWrapTxn{Txn: tx, putRowFn: func([]byte, []byte, txn.Rows) error {
			return dberr.New(reasons.TxTooLarge, "tx too large")
		}}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if !exec.IsTTLChunkSplitErr(err) {
			t.Fatalf("err=%v, want split error", err)
		}
		if res.VisitedRows != 0 || !res.FailedPK.IsSome() {
			t.Fatalf("res = %+v, want VisitedRows=0 and FailedPK set", res)
		}
	})
}

func TestTTLChunkPostCommitPeekFailure(t *testing.T) {
	t.Run("fatal_error_preserves_counters_and_reports_peek_err", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pkf (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id), INDEX (exp))"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pkf (id, exp, note) VALUES (1, %s, 'x'), (2, %s, 'y')", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
		sentinel := errors.New("peek snapshot failed")
		var snapCalls int
		origCoord := l.sharedRefs
		l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: l.snapshots,
			Catalogs:  l.catalogs,
			Now:       l.now,
			MonoNow:   l.monoNow,
			ReadLSN:   l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				snapCalls++
				if snapCalls == 2 {
					return nil, sentinel
				}
				return l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        l.snapshot,
			CatchUpCatalog:    l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { l.sharedRefs = origCoord }()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "pkf")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk err = %v, want committed outcome carrying PeekErr", err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("out = %#v, want TTLChunkCommitted", out)
		}
		if len(c.ClearedColumns) != 1 || c.ClearedColumns[0].Name != "note" || c.ClearedColumns[0].Count != 1 {
			t.Fatalf("ClearedColumns = %v, want [{note 1}]", c.ClearedColumns)
		}
		if !c.PeekIncomplete || !errors.Is(c.PeekErr, sentinel) {
			t.Fatalf("PeekIncomplete=%v PeekErr=%v, want true and %v", c.PeekIncomplete, c.PeekErr, sentinel)
		}
	})

	t.Run("transient_conflict_sets_peek_incomplete", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pkc (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id), INDEX (exp))"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pkc (id, exp, note) VALUES (1, %s, 'x'), (2, %s, 'y')", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
		var snapCalls int
		origCoord := l.sharedRefs
		l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: l.snapshots,
			Catalogs:  l.catalogs,
			Now:       l.now,
			MonoNow:   l.monoNow,
			ReadLSN:   l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				snapCalls++
				if snapCalls == 2 {
					return nil, dberr.New(reasons.TxConflict, "conflict")
				}
				return l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        l.snapshot,
			CatchUpCatalog:    l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { l.sharedRefs = origCoord }()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "pkc")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk err = %v, want committed outcome with PeekIncomplete", err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("out = %#v, want TTLChunkCommitted", out)
		}
		if len(c.ClearedColumns) != 1 || c.ClearedColumns[0].Count != 1 {
			t.Fatalf("ClearedColumns = %v, want [{note 1}]", c.ClearedColumns)
		}
		if !c.PeekIncomplete || c.PeekErr != nil {
			t.Fatalf("PeekIncomplete=%v PeekErr=%v, want true and nil", c.PeekIncomplete, c.PeekErr)
		}
	})

	t.Run("shared_data_size_peek_conflict_not_dropped", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pks (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET 'longer', PRIMARY KEY (id), INDEX (exp)) SHARED"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pks (id, exp, note) VALUES (1, %s, 'x'), (2, %s, 'y')", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.SizeLimitExceeded, "shared data size exceeded", dberr.Field(reasons.MetadataLimit, "shared_data_size"))
			},
		}
		defer func() { l.adj = origAdj }()
		var snapCalls int
		origCoord := l.sharedRefs
		l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: l.snapshots,
			Catalogs:  l.catalogs,
			Now:       l.now,
			MonoNow:   l.monoNow,
			ReadLSN:   l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				snapCalls++
				if snapCalls == 2 {
					return nil, dberr.New(reasons.TxConflict, "conflict")
				}
				return l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        l.snapshot,
			CatchUpCatalog:    l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { l.sharedRefs = origCoord }()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "pks")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk err = %v", err)
		}
		if _, ok := out.(TTLChunkConflict); !ok {
			t.Fatalf("out = %#v, want TTLChunkConflict when post-shared_data_size peek hits conflict", out)
		}
	})

	t.Run("shared_data_size_peek_fatal_error_is_returned", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pksf (id INT64, exp TIMESTAMP, note STRING TTL (exp) SET 'longer', PRIMARY KEY (id), INDEX (exp)) SHARED"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pksf (id, exp, note) VALUES (1, %s, 'x'), (2, %s, 'y')", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.SizeLimitExceeded, "shared data size exceeded", dberr.Field(reasons.MetadataLimit, "shared_data_size"))
			},
		}
		defer func() { l.adj = origAdj }()
		sentinel := errors.New("peek snapshot failed")
		var snapCalls int
		origCoord := l.sharedRefs
		l.sharedRefs = sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:      sharedrefs.SingleShard(),
			Snapshots: l.snapshots,
			Catalogs:  l.catalogs,
			Now:       l.now,
			MonoNow:   l.monoNow,
			ReadLSN:   l.readLSN,
			ConfirmedSnapshot: func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error) {
				snapCalls++
				if snapCalls == 2 {
					return nil, sentinel
				}
				return l.confirmedSnapshot(ctx, minLSN)
			},
			SnapshotAt:        l.snapshot,
			CatchUpCatalog:    l.router.CatchUpCatalog,
			MinCatalogVersion: minCatalogVersion,
		})
		defer func() { l.sharedRefs = origCoord }()
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "pksf")})
		if !errors.Is(err, sentinel) || out != nil {
			t.Fatalf("out = %#v, err = %v, want nil outcome and %v", out, err, sentinel)
		}
	})
}

func TestTTLChunkPhase1BudgetsAndScanErrors(t *testing.T) {
	t.Run("mem_available_stops_after_first_row", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ma (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO ma (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "ma")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "ma", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		acct := tx.Account().Statement()
		if err := acct.Hold(account.MemoryMax / 2); err != nil {
			t.Fatal(err)
		}
		res, err := exec.ExecuteTTLChunk(tx, acct, sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 {
			t.Fatalf("res = (%+v, %v), want 1 applied and ReachedEnd=false", res, err)
		}
	})

	t.Run("row_mem_stops_before_second_row", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l,
			step("CREATE TABLE rt (id INT64, exp TIMESTAMP, PRIMARY KEY (id))"),
			step("CREATE TABLE rs (id INT64, tid INT64, pad STRING, PRIMARY KEY (id), LINK p (tid) TO rt) SET ttl = p.exp"),
		)
		batch(t, l,
			step(fmt.Sprintf("INSERT INTO rt (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))),
			step(fmt.Sprintf("INSERT INTO rs (id, tid, pad) VALUES (1, 1, '%s'), (2, 2, '%s')", strings.Repeat("a", 1024), strings.Repeat("b", 1024))),
		)
		tid := tableIDOf(t, l, "rs")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "rs", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		acct := tx.Account().Statement()
		linkReads := 0
		gt := &ttlGetWrapTxn{
			Txn: tx,
			cursorFn: func() (txn.ReadCursor, error) {
				c, cerr := tx.Cursor()
				if cerr != nil {
					return nil, cerr
				}
				return &ttlWrapCursor{
					ReadCursor: c,
					lookupRangeFn: func(lower, upper []byte, fn func(key, value []byte) error) error {
						linkReads++
						if linkReads == 2 {
							// After row 2's DecodeKVRow already ran, leave less memory than
							// row 2's rowMem (1 KiB pad) so the rowMem guard fires.
							if herr := acct.Hold(int(acct.Available()) - 512); herr != nil {
								return herr
							}
						}
						return c.LookupRange(lower, upper, fn)
					},
				}, nil
			},
		}
		res, err := exec.ExecuteTTLChunk(gt, acct, sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 {
			t.Fatalf("res = (%+v, linkReads=%d, %v), want 1 applied and ReachedEnd=false", res, linkReads, err)
		}
	})

	t.Run("max_read_bytes_stops_in_bitmap_loop", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE rb2 (id INT64, exp TIMESTAMP, pad STRING, PRIMARY KEY (id)) SET ttl = exp"))
		pad := strings.Repeat("p", 512)
		batch(t, l, step(fmt.Sprintf("INSERT INTO rb2 (id, exp, pad) VALUES (1, %s, '%s'), (2, %s, '%s')",
			ttlTS(base.Add(-time.Hour)), pad, ttlTS(base.Add(-time.Hour)), pad)))
		tid := tableIDOf(t, l, "rb2")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "rb2", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		opts.MaxReadBytes = 700
		gets := 0
		gt := &ttlGetWrapTxn{
			Txn: tx,
			getFn: func(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
				gets++
				return tx.Get(src, key)
			},
		}
		res, err := exec.ExecuteTTLChunk(gt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 || gets != 1 {
			t.Fatalf("res = (%+v, gets=%d, %v), want 1 applied, 1 get, and ReachedEnd=false", res, gets, err)
		}
	})

	t.Run("only_pks_budget_loop_stops", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE opb (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO opb (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "opb")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		tbl := d.(*catalog.Table)
		span, err := tablekey.TableRowSpan(tid, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		var pks [][]byte
		if err := tx.LookupRange(span.Start, span.End, func(k, _ []byte) error {
			_, _, pk, derr := tablekey.DecodeTableRowPrefix(k, tbl.TenantTypeID())
			if derr != nil {
				return derr
			}
			pks = append(pks, bytes.Clone(pk))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "opb", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid, OnlyPKs: pks, MaxScanRows: opt.Some(1)})
		if err != nil {
			t.Fatal(err)
		}
		gets := 0
		gt := &ttlGetWrapTxn{
			Txn: tx,
			getFn: func(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
				gets++
				return tx.Get(src, key)
			},
		}
		res, err := exec.ExecuteTTLChunk(gt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 || gets != 1 {
			t.Fatalf("res = (%+v, gets=%d, %v), want 1 applied, 1 get, and ReachedEnd=false", res, gets, err)
		}
	})

	t.Run("phase2_read_record_stop", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE p2r (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO p2r (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "p2r")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2r", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		lowRR := false
		wt := &ttlWrapTxn{
			Txn: tx,
			remainingReadRecordFn: func() int64 {
				if lowRR {
					return 0
				}
				return tx.RemainingReadRecord()
			},
			deleteRowFn: func(key []byte, rows txn.Rows) error {
				lowRR = true
				return tx.DeleteRow(key, rows)
			},
		}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 || !res.LastPK.IsSome() {
			t.Fatalf("res = (%+v, %v), want 1 applied and ReachedEnd=false", res, err)
		}
	})

	t.Run("index_scan_split_err_sets_failed_pk", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ixs (id INT64, exp TIMESTAMP, pad STRING, PRIMARY KEY (exp, id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO ixs (id, exp, pad) VALUES (1, %s, '%s')", ttlTS(base.Add(-time.Hour)), strings.Repeat("p", 1024))))
		tid := tableIDOf(t, l, "ixs")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		tbl := d.(*catalog.Table)
		span, err := tablekey.TableRowSpan(tid, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		var pk1 []byte
		if err := tx.LookupRange(span.Start, span.End, func(k, _ []byte) error {
			_, _, pk, derr := tablekey.DecodeTableRowPrefix(k, tbl.TenantTypeID())
			if derr != nil {
				return derr
			}
			pk1 = bytes.Clone(pk)
			return errors.New("stop")
		}); err == nil || pk1 == nil {
			t.Fatalf("expected pk1, err=%v", err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "ixs", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		acct := tx.Account().Statement()
		// Leave less memory than evalCandidate's acct.Hold(rowMem) (~1 KiB row) so
		// evaluation fails with statement_memory on the PK-ordered index scan path.
		calls := 0
		gt := &ttlGetWrapTxn{
			Txn: tx,
			lookupRangeFn: func(lower, upper []byte, fn func(key, value []byte) error) error {
				calls++
				if herr := acct.Hold(int(acct.Available()) - 500); herr != nil {
					return herr
				}
				return tx.LookupRange(lower, upper, fn)
			},
			cursorFn: func() (txn.ReadCursor, error) {
				c, cerr := tx.Cursor()
				if cerr != nil {
					return nil, cerr
				}
				return &ttlWrapCursor{
					ReadCursor: c,
					lookupRangeFn: func(lower, upper []byte, fn func(key, value []byte) error) error {
						calls++
						if herr := acct.Hold(int(acct.Available()) - 500); herr != nil {
							return herr
						}
						return c.LookupRange(lower, upper, fn)
					},
				}, nil
			},
		}
		res, err := exec.ExecuteTTLChunk(gt, acct, sel, nil, upd, l.lead, opts)
		if !exec.IsTTLChunkSplitErr(err) {
			t.Fatalf("err=%v calls=%d avail=%d res=%+v, want split error", err, calls, acct.Available(), res)
		}
		gotPK, hasPK := res.FailedPK.Get()
		if res.VisitedRows != 0 || !hasPK || !bytes.Equal(gotPK, pk1) {
			t.Fatalf("res = %+v, want VisitedRows=0 and FailedPK=%x", res, pk1)
		}
	})

	t.Run("delete_updates_last_handled_pk_past_skip", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE dlp (id INT64, exp TIMESTAMP, bad TIMESTAMP, PRIMARY KEY (id)) SET ttl = CASE WHEN id = 1 THEN bad + 1000d ELSE exp END"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO dlp (id, exp, bad) VALUES (1, %s, TIMESTAMP '9999-12-31T00:00:00Z'), (2, %s, %s), (3, %s, %s)",
			ttlTS(base.Add(-time.Hour)),
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)),
			ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
		tid := tableIDOf(t, l, "dlp")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		defer func() { _ = tx.Close() }()
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		tbl := d.(*catalog.Table)
		span, err := tablekey.TableRowSpan(tid, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		var pk2 []byte
		idx := 0
		if err := tx.LookupRange(span.Start, span.End, func(k, _ []byte) error {
			idx++
			if idx == 2 {
				_, _, pk, derr := tablekey.DecodeTableRowPrefix(k, tbl.TenantTypeID())
				if derr != nil {
					return derr
				}
				pk2 = bytes.Clone(pk)
				return errors.New("stop")
			}
			return nil
		}); err == nil || pk2 == nil {
			t.Fatalf("expected pk2, err=%v", err)
		}
		sel, upd, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "dlp", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		deletes := 0
		wt := &ttlWrapTxn{
			Txn: tx,
			deleteRowFn: func(key []byte, rows txn.Rows) error {
				deletes++
				if deletes == 2 {
					return dberr.New(reasons.TxTooLarge, "tx too large")
				}
				return tx.DeleteRow(key, rows)
			},
		}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, upd, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 || len(res.Skipped) != 1 {
			t.Fatalf("res = (%+v, %v), want 1 skipped, 1 applied, ReachedEnd=false", res, err)
		}
		gotPK, hasPK := res.LastPK.Get()
		if !hasPK || !bytes.Equal(gotPK, pk2) {
			t.Fatalf("LastPK = %x, want pk2 %x", gotPK, pk2)
		}
	})
}

type ttlGetWrapTxn struct {
	exec.Txn
	getFn         func(src catalog.ReadSource, key []byte) ([]byte, bool, error)
	lookupRangeFn func(lower, upper []byte, fn func(key, value []byte) error) error
	cursorFn      func() (txn.ReadCursor, error)
}

func (w *ttlGetWrapTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if w.getFn != nil {
		return w.getFn(src, key)
	}
	return w.Txn.Get(src, key)
}

func (w *ttlGetWrapTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if w.lookupRangeFn != nil {
		return w.lookupRangeFn(lower, upper, fn)
	}
	return w.Txn.LookupRange(lower, upper, fn)
}

func (w *ttlGetWrapTxn) Cursor() (txn.ReadCursor, error) {
	if w.cursorFn != nil {
		return w.cursorFn()
	}
	return w.Txn.Cursor()
}

type ttlWrapCursor struct {
	txn.ReadCursor
	lookupRangeFn func(lower, upper []byte, fn func(key, value []byte) error) error
}

func (c *ttlWrapCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if c.lookupRangeFn != nil {
		return c.lookupRangeFn(lower, upper, fn)
	}
	return c.ReadCursor.LookupRange(lower, upper, fn)
}
