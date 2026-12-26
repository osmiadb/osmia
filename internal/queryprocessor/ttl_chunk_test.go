package queryprocessor

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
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
