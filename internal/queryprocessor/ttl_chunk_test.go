package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestTTLChunkOriginFenceIdleClockAndIdempotence(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	l := newEnv(t, true).start(t, clk)
	spy := &spyStatsRecorder{}
	l.stats = spy

	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ttl_t (tn tk_string, id INT64, exp TIMESTAMP, PRIMARY KEY (id), INDEX (exp)) TENANT KEY (tn) SET ttl = exp"),
		step("CREATE TABLE ttl_del (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspaceTenantOf(tn)
	due := base.Add(10 * time.Minute)
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{
		step(fmt.Sprintf("INSERT INTO ttl_t (id, exp) VALUES (1, TIMESTAMP '%s')", due.UTC().Format(time.RFC3339Nano))),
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
	if c.DeletedRows != 1 {
		t.Fatalf("DeletedRows = %d, want 1", c.DeletedRows)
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

	// Re-running after deletion commits zero entries (idempotence).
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

func runTTLPass(t *testing.T, l *Processor, id ids.ObjectID, tn opt.Val[keyspace.Tenant]) (deleted int, next opt.Val[time.Time], usedIdx bool, chunks int) {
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

func TestTTLChunkIndexedScanFlatWork(t *testing.T) {
	workmeter.Check(t, "indexed row TTL kv entries", workmeter.Sizes{Small: 100, Large: 1000}, workmeter.Flat{Slack: 4}, func(n int) uint64 {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ttl_flat (id INT64, expires_at TIMESTAMP, PRIMARY KEY (id), INDEX (expires_at)) SET ttl = expires_at"))
		const expired = 5
		ttlBulkInsert(t, l, "ttl_flat (id, expires_at)", expired, func(i int) string {
			return fmt.Sprintf("(%d, %s)", i+1, ttlTS(base.Add(-time.Duration(i+1)*time.Minute)))
		})
		ttlBulkInsert(t, l, "ttl_flat (id, expires_at)", n, func(i int) string {
			return fmt.Sprintf("(%d, %s)", expired+i+1, ttlTS(base.Add(time.Duration(i+1)*time.Hour)))
		})
		counter := &workReadStorage{Storage: l.storage}
		l.storage = counter
		counter.reset()

		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "ttl_flat")})
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: %v", err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("outcome = %#v, want TTLChunkCommitted", out)
		}
		if !c.UsedIndex || c.DeletedRows != expired || !c.ReachedEnd {
			t.Fatalf("n=%d: outcome=%+v, want UsedIndex=true DeletedRows=%d ReachedEnd=true", n, c, expired)
		}
		wantNext := base.Add(time.Hour)
		if got, ok := c.NextFutureDeadline.Get(); !ok || !got.Equal(wantNext) {
			t.Fatalf("n=%d: NextFutureDeadline=%v, want %v", n, c.NextFutureDeadline, wantNext)
		}
		total := counter.counts().total()
		if total == 0 {
			t.Fatalf("n=%d: measured 0 KV entries", n)
		}
		return total
	})
}

func TestTTLChunkRowTTLEnforcedLinkRejected(t *testing.T) {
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
}

func TestTTLChunkIndexNextFuture(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE ud (id INT64, received_at TIMESTAMP, PRIMARY KEY (id), INDEX (received_at)) SET ttl = received_at + 1d"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO ud (id, received_at) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-48*time.Hour)), ttlTS(base))))
	id := tableIDOf(t, l, "ud")
	deleted, next, idx, _ := runTTLPass(t, l, id, opt.None[keyspace.Tenant]())
	if !idx || deleted != 1 {
		t.Fatalf("deleted=%d idx=%v, want 1 and true", deleted, idx)
	}
	if got, ok := next.Get(); !ok || !got.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("next=%v (offset %v), want base+24h", next, got.Sub(base))
	}
	// Empty second pass must still peek and report base+24h.
	deleted2, next2, idx2, _ := runTTLPass(t, l, id, opt.None[keyspace.Tenant]())
	if !idx2 || deleted2 != 0 {
		t.Fatalf("second pass deleted=%d idx=%v, want 0 and true", deleted2, idx2)
	}
	if got, ok := next2.Get(); !ok || !got.Equal(base.Add(24*time.Hour)) {
		t.Fatalf("second pass next=%v, want base+24h", next2)
	}
}

func TestTTLChunkResumeOrder(t *testing.T) {
	for _, tc := range []struct {
		name, ddl, cols string
		reverseTS       bool
	}{
		{"two_indexes", "CREATE TABLE q (id INT64, exp TIMESTAMP, e2 TIMESTAMP, pad STRING, PRIMARY KEY (id), INDEX (exp), INDEX (e2)) SET ttl = exp", "id, exp, e2, pad", false},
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
			d, next, _, chunks := runTTLPass(t, l, tableIDOf(t, l, "q"), opt.None[keyspace.Tenant]())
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
	_, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "pf"), opt.None[keyspace.Tenant]())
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
	_, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "dep"), opt.Some(keyspaceTenantOf(tn)))
	if got, ok := next.Get(); !ok || !got.Equal(due) {
		t.Fatalf("tenant-skip next deadline = %v, want %v", next, due)
	}
}

type ttlWrapTxn struct {
	exec.Txn
	lookupRangeFn         func(lower, upper []byte, fn func(key, value []byte) error) error
	cursorFn              func() (txn.ReadCursor, error)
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

func (w *ttlWrapTxn) DeleteRow(key []byte, rows txn.Rows) error {
	if w.deleteRowFn != nil {
		return w.deleteRowFn(key, rows)
	}
	return w.Txn.DeleteRow(key, rows)
}

func TestTTLChunkTxTooLargeBreaksAndAfterPKAndPeekRealError(t *testing.T) {
	t.Run("tx_too_large_delete", func(t *testing.T) {
		if !exec.IsTTLChunkSplitErr(dberr.New(reasons.TxTooLarge, "tx too large")) {
			t.Fatal("TxTooLarge must be a split error")
		}
		if !exec.IsTTLChunkSplitErr(dberr.New(reasons.SizeLimitExceeded, "oom", dberr.Field(reasons.MetadataLimit, "statement_memory"))) {
			t.Fatal("statement_memory must be a split error")
		}
		if exec.IsTTLChunkSplitErr(dberr.New(reasons.SizeLimitExceeded, "sd", dberr.Field(reasons.MetadataLimit, "shared_data_size"))) {
			t.Fatal("shared_data_size must not be a split error")
		}
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE d (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO d (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(-time.Hour)))))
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "d", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		writes := 0
		wt := &ttlWrapTxn{Txn: tx}
		wt.deleteRowFn = func(key []byte, rows txn.Rows) error {
			writes++
			if writes == 2 {
				return dberr.New(reasons.TxTooLarge, "tx too large")
			}
			return tx.DeleteRow(key, rows)
		}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 1 || writes != 2 {
			t.Fatalf("delete TX_TOO_LARGE break = (%+v, writes=%d, %v), want 1 applied and ReachedEnd=false", res, writes, err)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "ap", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid, AfterPK: opt.Some(pkBytes)})
		if err != nil {
			t.Fatal(err)
		}
		var gotLower []byte
		wt := &ttlWrapTxn{Txn: tx, lookupRangeFn: func(lower, upper []byte, fn func(key, value []byte) error) error {
			gotLower = bytes.Clone(lower)
			return tx.LookupRange(lower, upper, fn)
		}}
		if _, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, l.lead, opts); err != nil {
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
			deleted, _, _, chunks := runTTLPass(t, l, tableIDOf(t, l, "src"), opt.None[keyspace.Tenant]())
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
		step("CREATE TABLE src (id STRING, tid STRING, pad STRING, PRIMARY KEY (id), LINK p (tid) TO tgt) SET ttl = p.exp"))
	ttlBulkInsert(t, l, "tgt (id, exp)", n, func(i int) string {
		d := base.Add(time.Hour)
		if i == n-1 {
			d = base.Add(-time.Hour)
		}
		return fmt.Sprintf("('%s', %s)", ttlTestUUID(1, i), ttlTS(d))
	})
	pad := strings.Repeat("p", 400)
	ttlBulkInsert(t, l, "src (id, tid, pad)", n, func(i int) string {
		return fmt.Sprintf("('%s', '%s', '%s')", ttlTestUUID(2, i), ttlTestUUID(1, i), pad)
	})
	var after opt.Val[[]byte]
	var deleted uint64
	for chunk := 1; ; chunk++ {
		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{TableID: tableIDOf(t, l, "src"), AfterPK: after})
		if err != nil {
			t.Fatalf("chunk %d: err=%v", chunk, err)
		}
		c, ok := out.(TTLChunkCommitted)
		if !ok {
			t.Fatalf("chunk %d: %#v", chunk, out)
		}
		deleted += c.DeletedRows
		if c.ReachedEnd {
			if deleted != 1 {
				t.Fatalf("deleted = %d, want 1", deleted)
			}
			return
		}
		after = c.LastPK
	}
}

func TestTTLChunkDeletedRowNoFutureDeadline(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l, step("CREATE TABLE ses (id INT64, expires TIMESTAMP, PRIMARY KEY (id)) SET ttl = expires"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO ses (id, expires) VALUES (1, %s)", ttlTS(base.Add(-time.Minute)))))
	d, next, _, _ := runTTLPass(t, l, tableIDOf(t, l, "ses"), opt.None[keyspace.Tenant]())
	if d != 1 || next.IsSome() {
		t.Fatalf("deleted=%d next=%v on an empty table, want none", d, next)
	}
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
	batch(t, l, step("CREATE TABLE dbl (id INT64, exp TIMESTAMP, bad TIMESTAMP, keep BOOL, "+cols+"pad STRING, PRIMARY KEY (id)"+idx+") SET ttl = CASE WHEN keep THEN exp ELSE bad + 1000d END"))
	big := strings.Repeat("x", 920<<10)
	for i := 1; i <= 7; i++ {
		pad, keep, bad := big, "true", ttlTS(base.Add(-time.Hour))
		if i == 4 {
			pad, keep, bad = "", "false", "TIMESTAMP '9999-12-31T00:00:00Z'"
		}
		batch(t, l, step(fmt.Sprintf("INSERT INTO dbl (id, exp, bad, keep, pad) VALUES (%d, %s, %s, %s, '%s')", i, ttlTS(base.Add(-time.Hour)), bad, keep, pad)))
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
			if s.Reason == metrics.TableTTLSkipValueOutOfRange {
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

func TestTTLChunkExternalCellReadBudget(t *testing.T) {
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
}

func TestTTLChunkNeedOfWriteColumns(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	base := clk.WallNow().Time().Truncate(time.Microsecond)
	batch(t, l,
		step("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE nd (id INT64, rowexp TIMESTAMP, ix INT64, uq STRING, pid INT64, keepme STRING, note STRING, up STRING AS (note || '!') STORED, PRIMARY KEY (id), INDEX (ix), INDEX (pid), UNIQUE (uq), LINK l (pid) TO p ENFORCED) SET ttl = rowexp"))
	past, far := ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour))
	batch(t, l, step("INSERT INTO p (id) VALUES (1), (2)"),
		step(fmt.Sprintf("INSERT INTO nd (id, rowexp, ix, uq, pid, keepme, note) VALUES (1, %s, 7, 'u1', 1, 'k1', 'n1'), (2, %s, 7, 'u2', 2, 'k2', 'n2')", past, far)))
	d, _, _, _ := runTTLPass(t, l, tableIDOf(t, l, "nd"), opt.None[keyspace.Tenant]())
	if d != 1 {
		t.Fatalf("deleted=%d, want 1", d)
	}
	rows := query(t, l, "SELECT id, ix, uq, pid, keepme, note, up FROM nd WHERE ix = 7").Rows
	if len(rows) != 1 || rows[0][2].AsString() != "u2" || rows[0][4].AsString() != "k2" || rows[0][5].AsString() != "n2" || rows[0][6].AsString() != "n2!" {
		t.Fatalf("rows=%v", rows)
	}
	if n := len(query(t, l, "SELECT id FROM nd WHERE uq = 'u2'").Rows); n != 1 {
		t.Fatalf("unique u2 finds %d", n)
	}
	// The key, the unique entry, and the link of row 1 are gone.
	batch(t, l, step("DELETE FROM p WHERE id = 1"))
	batch(t, l, step(fmt.Sprintf("INSERT INTO nd (id, rowexp, ix, uq, pid, keepme, note) VALUES (3, %s, 8, 'u1', 2, 'k', 'n')", far)))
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "sc", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid, MaxScanRows: opt.Some(2)})
		if err != nil {
			t.Fatal(err)
		}
		res, err := exec.ExecuteTTLChunk(tx, tx.Account().Statement(), sel, nil, l.lead, opts)
		if err != nil || res.ReachedEnd || len(res.Applied) != 2 || !res.LastPK.IsSome() {
			t.Fatalf("MaxScanRows=2 res = (%+v, %v), want 2 applied and ReachedEnd=false", res, err)
		}

		// Phase 1 TX_TOO_LARGE on row 0 vs row 1 reports exact VisitedRows and FailedPK.
		for _, failAt := range []int{1, 2} {
			s2, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
			if err != nil {
				t.Fatal(err)
			}
			tx2 := l.newTxWithShared(s2, nil, newRequest(t.Context(), tenant.Key{}))
			sel2, opts2, err := buildTTLPlans(tx2, s2.Scan, tbl, "public", "sc", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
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
			res2, err := exec.ExecuteTTLChunk(wt, tx2.Account().Statement(), sel2, nil, l.lead, opts2)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2d", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		wt := &ttlWrapTxn{Txn: tx, deleteRowFn: func([]byte, txn.Rows) error {
			return dberr.New(reasons.TxTooLarge, "tx too large")
		}}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, l.lead, opts)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2u", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		wt := &ttlWrapTxn{Txn: tx, deleteRowFn: func([]byte, txn.Rows) error {
			return dberr.New(reasons.SizeLimitExceeded, "oom", dberr.Field(reasons.MetadataLimit, "statement_memory"))
		}}
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, l.lead, opts)
		if !exec.IsTTLChunkSplitErr(err) {
			t.Fatalf("err=%v, want split error", err)
		}
		if res.VisitedRows != 1 || !res.FailedPK.IsSome() {
			t.Fatalf("res = %+v, want VisitedRows=1 and FailedPK set", res)
		}
	})
}

func TestTTLChunkPostCommitPeekFailure(t *testing.T) {
	t.Run("fatal_error_preserves_counters_and_reports_peek_err", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pkf (id INT64, exp TIMESTAMP, PRIMARY KEY (id), INDEX (exp)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pkf (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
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
		if c.DeletedRows != 1 {
			t.Fatalf("DeletedRows = %d, want 1", c.DeletedRows)
		}
		if !c.PeekIncomplete || !errors.Is(c.PeekErr, sentinel) {
			t.Fatalf("PeekIncomplete=%v PeekErr=%v, want true and %v", c.PeekIncomplete, c.PeekErr, sentinel)
		}
	})

	t.Run("transient_conflict_sets_peek_incomplete", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE pkc (id INT64, exp TIMESTAMP, PRIMARY KEY (id), INDEX (exp)) SET ttl = exp"))
		batch(t, l, step(fmt.Sprintf("INSERT INTO pkc (id, exp) VALUES (1, %s), (2, %s)", ttlTS(base.Add(-time.Hour)), ttlTS(base.Add(time.Hour)))))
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
		if c.DeletedRows != 1 {
			t.Fatalf("DeletedRows = %d, want 1", c.DeletedRows)
		}
		if !c.PeekIncomplete || c.PeekErr != nil {
			t.Fatalf("PeekIncomplete=%v PeekErr=%v, want true and nil", c.PeekIncomplete, c.PeekErr)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "ma", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		acct := tx.Account().Statement()
		if err := acct.Hold(account.MemoryMax / 2); err != nil {
			t.Fatal(err)
		}
		res, err := exec.ExecuteTTLChunk(tx, acct, sel, nil, l.lead, opts)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "rs", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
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
		res, err := exec.ExecuteTTLChunk(gt, acct, sel, nil, l.lead, opts)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "rb2", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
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
		res, err := exec.ExecuteTTLChunk(gt, tx.Account().Statement(), sel, nil, l.lead, opts)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "p2r", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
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
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, l.lead, opts)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "ixs", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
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
		res, err := exec.ExecuteTTLChunk(gt, acct, sel, nil, l.lead, opts)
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "dlp", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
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
		res, err := exec.ExecuteTTLChunk(wt, tx.Account().Statement(), sel, nil, l.lead, opts)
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

type ttlKeyReadStorage struct {
	Storage
	tableRowReads   atomic.Uint64
	indexEntryReads atomic.Uint64
	rowIDMapReads   atomic.Uint64
	onGet           func(key []byte)
	onTableRowKey   func(key []byte)
}

func (s *ttlKeyReadStorage) reset() {
	s.tableRowReads.Store(0)
	s.indexEntryReads.Store(0)
	s.rowIDMapReads.Store(0)
}

func (s *ttlKeyReadStorage) record(key []byte) {
	switch {
	case bytes.HasPrefix(key, keys.TableRow.Tag()):
		s.tableRowReads.Add(1)
		if s.onTableRowKey != nil {
			s.onTableRowKey(key)
		}
	case bytes.HasPrefix(key, keys.IndexEntry.Tag()):
		s.indexEntryReads.Add(1)
	case bytes.HasPrefix(key, keys.RowIdMap.Tag()):
		s.rowIDMapReads.Add(1)
	}
}

func (s *ttlKeyReadStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return ttlKeyReadView{View: v, s: s}, nil
}

type ttlKeyReadView struct {
	View
	s *ttlKeyReadStorage
}

func (v ttlKeyReadView) Get(key []byte) ([]byte, bool, error) {
	v.s.record(key)
	if v.s.onGet != nil {
		v.s.onGet(key)
	}
	return v.View.Get(key)
}

func (v ttlKeyReadView) wrapScan(scan func(lower, upper []byte, fn func(key, value []byte) error) error, lower, upper []byte, fn func(key, value []byte) error) error {
	return scan(lower, upper, func(key, value []byte) error {
		v.s.record(key)
		return fn(key, value)
	})
}

func (v ttlKeyReadView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.wrapScan(v.View.Scan, lower, upper, fn)
}

func (v ttlKeyReadView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.wrapScan(v.View.ScanReverse, lower, upper, fn)
}

func (v ttlKeyReadView) Cursor() (cursor.RangeCursor, error) {
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	return ttlKeyReadCursor{RangeCursor: c, v: v}, nil
}

type ttlKeyReadCursor struct {
	cursor.RangeCursor
	v ttlKeyReadView
}

func (c ttlKeyReadCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.v.wrapScan(c.RangeCursor.Scan, lower, upper, fn)
}

func (c ttlKeyReadCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.v.wrapScan(c.RangeCursor.ScanReverse, lower, upper, fn)
}

func TestScanBitmapKVByPKFallbackAfterPKAndSingleEval(t *testing.T) {
	t.Run("backlog_skips_low_pk_future_rows", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE bl (id INT64, e TIMESTAMP, PRIMARY KEY (id), INDEX (e)) SET ttl = e"))
		const (
			futureRows  = 1000
			expiredRows = 6000
			chunkRows   = 500
		)
		ttlBulkInsert(t, l, "bl (id, e)", futureRows, func(i int) string {
			return fmt.Sprintf("(%d, %s)", i+1, ttlTS(base.Add(time.Duration(i+1)*time.Hour)))
		})
		ttlBulkInsert(t, l, "bl (id, e)", expiredRows, func(i int) string {
			return fmt.Sprintf("(%d, %s)", 1000000+i, ttlTS(base.Add(-time.Hour)))
		})
		tid := tableIDOf(t, l, "bl")
		rs := &ttlKeyReadStorage{Storage: l.storage}
		l.storage = rs

		var (
			after   opt.Val[[]byte]
			prevPK  []byte
			deleted int
		)
		for chunk := range 20 {
			rs.reset()
			afterBytes, hasAfter := after.Get()
			sawPriorPK := false
			rs.onTableRowKey = func(key []byte) {
				if !hasAfter {
					return
				}
				_, _, pk, err := tablekey.DecodeTableRowPrefix(key, 0)
				if err != nil {
					t.Errorf("chunk %d: decode row key %x: %v", chunk, key, err)
					return
				}
				if bytes.Compare(pk, afterBytes) <= 0 {
					sawPriorPK = true
				}
			}
			out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{
				TableID:     tid,
				AfterPK:     after,
				MaxScanRows: opt.Some(chunkRows),
			})
			rs.onTableRowKey = nil
			if err != nil {
				t.Fatalf("chunk %d: %v", chunk, err)
			}
			cm, ok := out.(TTLChunkCommitted)
			if !ok {
				t.Fatalf("chunk %d: outcome = %T, want TTLChunkCommitted", chunk, out)
			}
			if sawPriorPK {
				t.Fatalf("chunk %d: fallback scanned table_row key with PK <= afterPK (%x)", chunk, afterBytes)
			}
			for _, a := range cm.Applied {
				if hasAfter && bytes.Compare(a.PK, afterBytes) <= 0 {
					t.Fatalf("chunk %d: delivered PK %x <= afterPK %x", chunk, a.PK, afterBytes)
				}
				if prevPK != nil && bytes.Compare(a.PK, prevPK) <= 0 {
					t.Fatalf("chunk %d: PK %x out of order after %x", chunk, a.PK, prevPK)
				}
				prevPK = a.PK
			}
			rowReads := rs.tableRowReads.Load()
			// Chunks 1..3 remain > 4096 expired rows and must clip past futureRows.
			if chunk >= 1 && chunk <= 3 && rowReads >= futureRows {
				t.Fatalf("chunk %d: table_row reads = %d, want < %d (afterPK did not skip low-PK future rows)", chunk, rowReads, futureRows)
			}
			deleted += len(cm.Applied)
			if cm.ReachedEnd {
				break
			}
			after = cm.LastPK
		}
		if deleted != expiredRows {
			t.Fatalf("deleted = %d, want %d", deleted, expiredRows)
		}
	})

	t.Run("distinct_deadlines_single_bitmap_eval", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE db (id INT64, e TIMESTAMP, PRIMARY KEY (id), INDEX (e)) SET ttl = e"))
		const rows = 5000
		ttlBulkInsert(t, l, "db (id, e)", rows, func(i int) string {
			return fmt.Sprintf("(%d, %s)", i+1, ttlTS(base.Add(-time.Duration(i+1)*time.Second)))
		})
		rs := &ttlKeyReadStorage{Storage: l.storage}
		l.storage = rs
		rs.reset()

		out, err := NewJobCoordinator(l).ExecuteTTLChunk(t.Context(), shardmap.GlobalID, TTLChunkRequest{
			TableID:     tableIDOf(t, l, "db"),
			MaxScanRows: opt.Some(1),
		})
		if err != nil {
			t.Fatal(err)
		}
		cm, ok := out.(TTLChunkCommitted)
		if !ok || len(cm.Applied) != 1 || cm.ReachedEnd {
			t.Fatalf("outcome = %#v, want 1 applied and ReachedEnd=false", out)
		}
		idxReads := rs.indexEntryReads.Load()
		if idxReads > rows+100 {
			t.Fatalf("index_entry reads = %d for %d distinct deadlines, want ~1x (no double bitmap eval)", idxReads, rows)
		}
	})
}

func TestScanBitmapKVByPKMapLoopAccountingAndCancel(t *testing.T) {
	setup := func(t *testing.T, ctx context.Context, onGet func(key []byte)) (*Processor, *ttlKeyReadStorage, *txn.Tx, *account.Statement, *plan.Select, exec.TTLChunkOptions) {
		t.Helper()
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE mp (id INT64, e TIMESTAMP, PRIMARY KEY (id), INDEX (e)) SET ttl = e"))
		ttlBulkInsert(t, l, "mp (id, e)", 4000, func(i int) string {
			return fmt.Sprintf("(%d, %s)", i+1, ttlTS(base.Add(-time.Hour)))
		})
		rs := &ttlKeyReadStorage{Storage: l.storage, onGet: onGet}
		l.storage = rs
		tid := tableIDOf(t, l, "mp")
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		tx.Account().EnableSeats(seats.NewPool(clk, 1), seats.NewStatement())
		t.Cleanup(func() { _ = tx.Close() })
		d, _, err := tx.Catalog().Descriptor(tid)
		if err != nil {
			t.Fatal(err)
		}
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "mp", tenant.Key{}, base, base, TTLChunkRequest{
			TableID: tid,
			AfterPK: opt.Some(bytes.Repeat([]byte{0xff}, 16)),
		})
		if err != nil {
			t.Fatal(err)
		}
		return l, rs, tx, tx.Account().Statement(), sel, opts
	}

	t.Run("work_units_scale_with_map_reads", func(t *testing.T) {
		l, rs, tx, acct, sel, opts := setup(t, t.Context(), nil)
		rs.reset()
		res, err := exec.ExecuteTTLChunk(tx, acct, sel, nil, l.lead, opts)
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: %v", err)
		}
		if !res.ReachedEnd || len(res.Applied) != 0 {
			t.Fatalf("res = %+v, want 0 applied and ReachedEnd=true", res)
		}
		if got := rs.rowIDMapReads.Load(); got != 4000 {
			t.Fatalf("row_id_map reads = %d, want 4000", got)
		}
		if got := tx.Account().WorkUnits(); got < 4000 {
			t.Fatalf("WorkUnits = %d, want >= 4000", got)
		}
		if got := acct.ActiveScopes(); got != 0 {
			t.Fatalf("ActiveScopes = %d, want 0", got)
		}
	})

	t.Run("cancel_stops_map_loop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var mapGets atomic.Uint64
		l, rs, tx, acct, sel, opts := setup(t, ctx, func(key []byte) {
			if bytes.HasPrefix(key, keys.RowIdMap.Tag()) {
				mapGets.Add(1)
				cancel()
			}
		})
		rs.reset()
		_, err := exec.ExecuteTTLChunk(tx, acct, sel, nil, l.lead, opts)
		if err == nil {
			t.Fatal("expected cancellation error from row_id_map loop")
		}
		if got := mapGets.Load(); got != 1 {
			t.Fatalf("row_id_map gets after cancel = %d, want 1", got)
		}
		if got := acct.ActiveScopes(); got != 0 {
			t.Fatalf("ActiveScopes = %d, want 0", got)
		}
	})
}

func TestScanBitmapKVByPKAfterPKAndMemoryAccounting(t *testing.T) {
	t.Run("sorted_path_after_pk_and_hold_release", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE sm (id INT64, e TIMESTAMP, PRIMARY KEY (id), INDEX (e)) SET ttl = e"))
		const total = 500
		const skip = 50
		ttlBulkInsert(t, l, "sm (id, e)", total, func(i int) string {
			return fmt.Sprintf("(%d, %s)", i+1, ttlTS(base.Add(-time.Hour)))
		})
		tid := tableIDOf(t, l, "sm")
		rs := &ttlKeyReadStorage{Storage: l.storage}
		l.storage = rs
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
		var pk50 []byte
		idx := 0
		if err := tx.LookupRange(span.Start, span.End, func(k, _ []byte) error {
			idx++
			if idx == skip {
				_, _, pk, derr := tablekey.DecodeTableRowPrefix(k, tbl.TenantTypeID())
				if derr != nil {
					return derr
				}
				pk50 = bytes.Clone(pk)
				return errors.New("stop")
			}
			return nil
		}); err == nil || pk50 == nil {
			t.Fatalf("expected pk50, err=%v", err)
		}
		sel, opts, err := buildTTLPlans(tx, s.Scan, tbl, "public", "sm", tenant.Key{}, base, base, TTLChunkRequest{
			TableID:     tid,
			AfterPK:     opt.Some(pk50),
			MaxScanRows: opt.Some(1),
		})
		if err != nil {
			t.Fatal(err)
		}
		acct := tx.Account().Statement()
		preMem := acct.Memory()
		var memAtFirstRow int64
		var capturedMem bool
		rs.onGet = func(key []byte) {
			if !capturedMem && bytes.HasPrefix(key, keys.TableRow.Tag()) {
				capturedMem = true
				memAtFirstRow = acct.Memory()
			}
		}
		res, err := exec.ExecuteTTLChunk(tx, acct, sel, nil, l.lead, opts)
		if err != nil {
			t.Fatalf("ExecuteTTLChunk: %v", err)
		}
		if len(res.Applied) != 1 || res.ReachedEnd {
			t.Fatalf("res = %+v, want 1 applied and ReachedEnd=false", res)
		}
		if bytes.Compare(res.Applied[0].PK, pk50) <= 0 {
			t.Fatalf("applied PK %x <= afterPK %x", res.Applied[0].PK, pk50)
		}
		wantHeld := int64((total - skip) * len(pk50))
		if !capturedMem || memAtFirstRow-preMem < wantHeld {
			t.Fatalf("memAtFirstRow=%d preMem=%d captured=%v, want delta >= %d (PKs must be held in scope)", memAtFirstRow, preMem, capturedMem, wantHeld)
		}
		if acct.Memory() >= memAtFirstRow {
			t.Fatalf("after return memory=%d >= memAtFirstRow=%d, want PK scope released", acct.Memory(), memAtFirstRow)
		}
		if got := acct.ActiveScopes(); got != 0 {
			t.Fatalf("ActiveScopes = %d, want 0", got)
		}
	})

	t.Run("overflow_falls_back_without_false_end", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		base := clk.WallNow().Time().Truncate(time.Microsecond)
		batch(t, l, step("CREATE TABLE ov (id INT64, e TIMESTAMP, PRIMARY KEY (id), INDEX (e)) SET ttl = e"))
		const rows = 3000
		ttlBulkInsert(t, l, "ov (id, e)", rows, func(i int) string {
			return fmt.Sprintf("(%d, %s)", i+1, ttlTS(base.Add(-time.Hour)))
		})
		tid := tableIDOf(t, l, "ov")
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
		sel, opts, err := buildTTLPlans(tx, s.Scan, d.(*catalog.Table), "public", "ov", tenant.Key{}, base, base, TTLChunkRequest{TableID: tid})
		if err != nil {
			t.Fatal(err)
		}
		acct := tx.Account().Statement()
		if err := acct.Hold(account.MemoryMax - 12<<10); err != nil {
			t.Fatal(err)
		}
		res, err := exec.ExecuteTTLChunk(tx, acct, sel, nil, l.lead, opts)
		if err == nil && res.ReachedEnd && len(res.Applied) < rows {
			t.Fatalf("applied=%d end=%v: expired rows were skipped while reporting ReachedEnd=true", len(res.Applied), res.ReachedEnd)
		}
		if got := acct.ActiveScopes(); got != 0 {
			t.Fatalf("ActiveScopes = %d, want 0", got)
		}
	})
}
