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
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestTTLChunkOriginFenceIdleClockAndNoRewrite(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	base := clk.Now().Truncate(time.Microsecond)
	l := newEnv(t, true).start(t, clk)
	spy := &spyStatsRecorder{}
	l.stats = spy

	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ttl_t (tn tk_string, id INT64, exp TIMESTAMP, note STRING TTL (exp) SET '', PRIMARY KEY (id), INDEX (exp)) TENANT KEY (tn)"),
		step("CREATE TABLE ttl_del (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp))"),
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
	if req.MinCommitTime.Before(due) || !req.MinCommitTime.Equal(c.LeaderNow) {
		t.Fatalf("req.MinCommitTime = %v, c.LeaderNow = %v, due = %v; want MinCommitTime == LeaderNow >= due", req.MinCommitTime, c.LeaderNow, due)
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

func TestTTLChunkDependentsExistRowAndColumn(t *testing.T) {
	t.Run("column_ttl_unique", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.Now().Truncate(time.Microsecond)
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
			step("CREATE TABLE par (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))"),
		)
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("CREATE TABLE chi (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par ENFORCED)")}, nil, nil); err == nil {
			t.Fatal("expected ENFORCED link to row-TTL table to be rejected")
		}
		batch(t, l,
			step("CREATE TABLE par2 (id INT64, at TIMESTAMP, PRIMARY KEY (id))"),
			step("CREATE TABLE chi2 (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par2 ENFORCED)"),
		)
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("ALTER TABLE par2 SET TTL (at)")}, nil, nil); err == nil {
			t.Fatal("expected ALTER TABLE SET TTL on ENFORCED link target to be rejected")
		}
	})
}

func TestTTLChunkIndexNextFutureAndMaskedRow(t *testing.T) {
	t.Run("masked_row_hides_next", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.Now().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ud (id INT64, received_at TIMESTAMP, raw Nullable(STRING) TTL (received_at + INTERVAL '1 day') SET NULL, PRIMARY KEY (id), INDEX (received_at), TTL (received_at + INTERVAL '400 days'))"))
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
		base := clk.Now().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE two (id INT64, a TIMESTAMP, b TIMESTAMP, note STRING TTL (a) SET '', PRIMARY KEY (id), INDEX (a), INDEX (b), TTL (b))"))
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
	base := clk.Now().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE rb (id INT64, at TIMESTAMP, trial_end TIMESTAMP, keep Nullable(INTERVAL) TTL (trial_end) SET INTERVAL '1 day', PRIMARY KEY (id), TTL (at + keep))"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO rb (id, at, trial_end, keep) VALUES (1, %s, %s, NULL)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Minute)))))
	_, cleared, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "rb"), opt.None[keyspace.Tenant]())
	if cleared != 1 {
		t.Fatalf("cleared = %d, want 1", cleared)
	}
	want := base.Add(23 * time.Hour)
	if got, ok := next.Get(); !ok || !got.Equal(want) {
		t.Fatalf("next = %v, want %v", next, want)
	}
}

func TestTTLChunkLargeReplacementAndSplitOutcome(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.Now().Truncate(time.Microsecond)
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
		{"or", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING TTL (e2) SET '', PRIMARY KEY (id), INDEX (exp), INDEX (e2), TTL (exp))", "id, exp, e2, pad", false},
		{"compositepk", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id, e2), INDEX (exp), TTL (exp))", "id, exp, e2, pad", false},
		{"interval", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id), INDEX (exp), TTL (exp + INTERVAL '1 second'))", "id, exp, e2, pad", false},
		{"pkrange", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (exp, id), TTL (exp))", "id, exp, e2, pad", false},
		{"unique_composite", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id), UNIQUE (exp, id), TTL (exp))", "id, exp, e2, pad", false},
		{"unique_reverse_pk", "CREATE TABLE q (id INT64, exp TIMESTAMP, pad STRING, PRIMARY KEY (id), UNIQUE (exp), TTL (exp))", "id, exp, pad", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			l := newEnv(t, true).start(t, clk)
			base := clk.Now().Truncate(time.Microsecond)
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
	base := clk.Now().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE pf (id INT64, exp TIMESTAMP, PRIMARY KEY (id), INDEX (exp), TTL (exp + INTERVAL '30 days'))"))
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
	base := clk.Now().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE sh (id INT64, exp TIMESTAMP, pad STRING, PRIMARY KEY (id), TTL (exp)) SHARED"))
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
	base := clk.Now().Truncate(time.Microsecond)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE pol (tn tk_string, exp TIMESTAMP, PRIMARY KEY (tn)) TENANT KEY (tn)"),
		step("CREATE TABLE dep (tn tk_string, id INT64, PRIMARY KEY (id), LINK p (tn) TO pol, TTL (p.exp)) TENANT KEY (tn)"),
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
	lookupRangeFn func(lower, upper []byte, fn func(key, value []byte) error) error
	cursorFn      func() (txn.ReadCursor, error)
	putRowFn      func(key, value []byte, rows txn.Rows) error
	deleteRowFn   func(key []byte, rows txn.Rows) error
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
				ddl:  "CREATE TABLE d (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp))",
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
				base := clk.Now().Truncate(time.Microsecond)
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
				sel, upd, opts, err := buildTTLPlans(tx, d.(*catalog.Table), "public", "d", tenant.Key{}, base, TTLChunkRequest{TableID: tid})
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
		base := clk.Now().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ap (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp))"))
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
		sel, upd, opts, err := buildTTLPlans(tx, tbl, "public", "ap", tenant.Key{}, base, TTLChunkRequest{TableID: tid, AfterPK: opt.Some(pkBytes)})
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
		base := clk.Now().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pr (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp))"))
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
