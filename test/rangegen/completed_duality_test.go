package rangegen_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/test/rangegen"
)

// TestCompletedEventsRangeDualityAndZeroOCCReads verifies range-extraction
// duality, exact EXPLAIN metadata (object_type, key_type = "COMPLETED_AT",
// key_name = NULL, range_columns, key_ordered), and zero OCC reads across
// global and TENANT KEY Consumer, Queue, and Schedule targets using real
// delivered and settled 0x26 records.
func TestCompletedEventsRangeDualityAndZeroOCCReads(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	clk.Freeze()
	t0 := clk.Now().UTC().Truncate(time.Second)
	bg := backgroundtest.New(t, clk)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := node.Open(node.Options{
		InMemory: true,
		Clock:    clk,
		Metrics:  reg,
		Stop:     func(_ context.Context, err error) error { return err },
		Executor: bg,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			t.Errorf("close node: %v", cerr)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	env := &testNodeEnv{n: n, p: p}
	adminLP := mintTestAdminPrincipal(t, env)

	mustExec := func(tn tenant.Key, sqls ...string) {
		t.Helper()
		steps := make([]queryprocessor.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = queryprocessor.Step{SQL: s}
		}
		if _, err := executeTx(p, t.Context(), tn, steps, nil, nil); err != nil {
			t.Fatalf("ExecuteTx(%v, %v): %v", tn, sqls, err)
		}
	}
	mustExec(tenant.Key{},
		"CREATE TENANT TYPE IF NOT EXISTS "+rangegen.TenantType+" AS STRING",
		"CREATE STREAM gs (k INT64)",
		"CREATE CONSUMER gc ON gs WITH (max_deliver = 2, max_defer = 2, retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
		"CREATE QUEUE gq (k INT64) WITH (max_deliver = 2, max_defer = 2, retry_delay_min = '0.001 seconds', retry_delay_max = '0.001 seconds')",
		"CREATE SCHEDULE gsc WITH (cron = '0 0 * * *', max_deliver = 2, max_defer = 2)",
		"CREATE STREAM ts (ws "+rangegen.TenantType+", k INT64) TENANT KEY (ws)",
		"CREATE CONSUMER tc ON ts",
		"CREATE QUEUE tq (ws "+rangegen.TenantType+", k INT64) TENANT KEY (ws)",
	)
	resolveTen := func(id string) tenant.Key {
		t.Helper()
		if id == "" {
			return tenant.Key{}
		}
		tk, err := p.ResolveTenant(t.Context(), rangegen.TenantType, id, dberr.Sprintf("the tenant of the test"))
		if err != nil {
			t.Fatal(err)
		}
		return tk
	}
	// Seed 4 completed records per target spaced 1s, 2s, 2s, 4s from a per-target base time.
	seedTarget := func(tenID, obj, emitSQL string) (time.Time, string) {
		t.Helper()
		if _, err := clk.Advance(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		base := clk.Now().UTC()
		tk := resolveTen(tenID)
		for i := range 4 {
			if emitSQL == "" {
				mustExec(tk, "TRIGGER SCHEDULE "+obj)
			} else {
				mustExec(tk, fmt.Sprintf(emitSQL, i+1))
			}
		}
		ccap, err := auth.AuthorizeConsume(adminLP, tk)
		if err != nil {
			t.Fatal(err)
		}
		sub, err := n.Delivery().Subscribe(t.Context(), obj, tk, 0, ccap, delivery.RegisteredBinding(
			func(func(error), func(auth.LivePrincipal) error) (func(), error) { return func() {}, nil },
			func(error) {},
		))
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		if err := sub.AddCredits(10); err != nil {
			t.Fatal(err)
		}
		bg.RunUntilQuiet()
		var ev2ID string
		delays := []time.Duration{time.Second, time.Second, 0, 2 * time.Second}
		for i := range 4 {
			m, err := sub.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if delays[i] > 0 {
				if _, err := clk.Advance(delays[i]); err != nil {
					t.Fatal(err)
				}
			}
			if i == 1 {
				ev2ID = uuid.UUID(m.EventID).String()
			}
			switch i {
			case 0:
				mustExec(tk, fmt.Sprintf("ACK ON %s '%s'", obj, m.Receipt))
			case 1:
				mustExec(tk, fmt.Sprintf("TERM ON %s '%s' REASON 'bad'", obj, m.Receipt))
			case 2:
				mustExec(tk, fmt.Sprintf("ACK ON %s '%s'", obj, m.Receipt))
			case 3:
				mustExec(tk, fmt.Sprintf("TERM ON %s '%s' REASON 'last'", obj, m.Receipt))
			}
			bg.RunUntilQuiet()
		}
		return base, ev2ID
	}

	_ = t0
	baseGC, ev2GC := seedTarget("", "gc", "EMIT INTO gs (k) VALUES (%d)")
	baseGQ, ev2GQ := seedTarget("", "gq", "EMIT INTO gq (k) VALUES (%d)")
	baseGSC, ev2GSC := seedTarget("", "gsc", "")
	seedTarget("acme", "tc", "EMIT INTO ts (k) VALUES (%d)")
	seedTarget("acme", "tq", "EMIT INTO tq (k) VALUES (%d)")

	type explainExpect struct {
		objType string
		objName string
		rangeCs []string
		keyOrd  opt.Val[bool]
	}
	checkExplainAndZeroOCC := func(tenID, sql string, paginated bool, wantSeqs []uint64, wantExp explainExpect) {
		t.Helper()
		tk := resolveTen(tenID)
		tx := env.openDirectTx(t, tenID, tenID)
		defer func() { _ = tx.Close() }()
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		cat := tx.Catalog()
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{
			Scope:     bind.ScopeOf(tk),
			Query:     true,
			Paginated: paginated,
			ReadOnly:  true,
		})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		pl := plan.Build(bound.Statement)
		reads := plan.Reads(pl)
		if len(reads) != 1 {
			t.Fatalf("EXPLAIN %q produced %d reads, want 1", sql, len(reads))
		}
		r := reads[0]
		if r.ObjectType != wantExp.objType || r.Object != wantExp.objName || r.KeyType != catalog.KeyTypeCompletedAt || r.KeyName != "" || !slices.Equal(r.RangeColumns, wantExp.rangeCs) {
			t.Errorf("EXPLAIN %q = %+v, want type=%s obj=%s key=COMPLETED_AT key_name='' range=%v", sql, r, wantExp.objType, wantExp.objName, wantExp.rangeCs)
		}
		var gotKeyOrd opt.Val[bool]
		switch r.Order {
		case plan.KeyOrderedPage:
			gotKeyOrd = opt.Some(true)
		case plan.HeapPage:
			gotKeyOrd = opt.Some(false)
		case plan.NotPaged:
		}
		if gotKeyOrd != wantExp.keyOrd {
			t.Errorf("EXPLAIN %q key_ordered = %v, want %v", sql, gotKeyOrd, wantExp.keyOrd)
		}
		acct, err := tx.BeginStatement(0)
		if err != nil {
			t.Fatal(err)
		}
		var res exec.Result
		if paginated {
			res, err = exec.ExecutePage(tx, acct, pl, bind.Values(), directExecLeader{}, exec.PageRequest{Size: 10})
		} else {
			res, err = exec.Execute(tx, acct, pl, bind.Values(), directExecLeader{})
		}
		if err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
		var gotSeqs []uint64
		for _, row := range res.Rows {
			gotSeqs = append(gotSeqs, row[0].AsUint64())
		}
		if wantSeqs != nil && !slices.Equal(gotSeqs, wantSeqs) {
			t.Errorf("%q rows = %v, want %v", sql, gotSeqs, wantSeqs)
		}
		if occReads := tx.Reads(); len(occReads) != 0 {
			t.Errorf("%q recorded %d OCC reads (%+v), want 0", sql, len(occReads), occReads)
		}
	}

	for _, tc := range []struct {
		obj, typ, ev2 string
		base          time.Time
	}{
		{"gc", catalog.ObjectConsumer, ev2GC, baseGC},
		{"gq", catalog.ObjectQueue, ev2GQ, baseGQ},
		{"gsc", catalog.ObjectSchedule, ev2GSC, baseGSC},
	} {
		t1 := tc.base.Add(time.Second).Format(time.RFC3339Nano)
		t2 := tc.base.Add(2 * time.Second).Format(time.RFC3339Nano)
		t4 := tc.base.Add(4 * time.Second).Format(time.RFC3339Nano)
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") ORDER BY _completed_at ASC", false, []uint64{1, 2, 3, 4}, explainExpect{tc.typ, tc.obj, nil, opt.None[bool]()})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _completed_at >= TIMESTAMP '"+t2+"' AND _completed_at < TIMESTAMP '"+t4+"' ORDER BY _completed_at", true, []uint64{2, 3}, explainExpect{tc.typ, tc.obj, []string{"_completed_at"}, opt.Some(true)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _event_id = UUID '"+tc.ev2+"' ORDER BY _event_id", true, []uint64{2}, explainExpect{tc.typ, tc.obj, []string{"_event_id"}, opt.Some(false)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _completed_at BETWEEN TIMESTAMP '"+t1+"' AND TIMESTAMP '"+t2+"' ORDER BY _completed_at DESC", true, nil, explainExpect{tc.typ, tc.obj, []string{"_completed_at"}, opt.Some(true)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _completed_at > NULL ORDER BY _completed_at", true, nil, explainExpect{tc.typ, tc.obj, []string{"_completed_at"}, opt.Some(true)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _deliver_count >= 1 ORDER BY _deliver_count DESC, _seq ASC", true, []uint64{1, 2, 3, 4}, explainExpect{tc.typ, tc.obj, nil, opt.Some(false)})
	}
	for _, tc := range []struct {
		obj, typ string
	}{
		{"tc", catalog.ObjectConsumer},
		{"tq", catalog.ObjectQueue},
	} {
		checkExplainAndZeroOCC("acme", "SELECT _seq FROM completed_events("+tc.obj+") ORDER BY ws, _completed_at", true, []uint64{1, 2, 3, 4}, explainExpect{tc.typ, tc.obj, nil, opt.Some(true)})
		checkExplainAndZeroOCC("acme", "SELECT _seq FROM completed_events("+tc.obj+") ORDER BY _completed_at DESC, _event_id ASC", true, nil, explainExpect{tc.typ, tc.obj, nil, opt.Some(false)})
	}
}
