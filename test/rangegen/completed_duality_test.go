package rangegen_test

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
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
	type seedInfo struct {
		base  time.Time
		evIDs [4][16]byte
	}
	seedTarget := func(tenID, obj, emitSQL string) seedInfo {
		t.Helper()
		if _, err := clk.Advance(10 * time.Second); err != nil {
			t.Fatal(err)
		}
		info := seedInfo{base: clk.Now().UTC()}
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
			info.evIDs[i] = m.EventID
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
		return info
	}

	infoGC := seedTarget("", "gc", "EMIT INTO gs (k) VALUES (%d)")
	infoGQ := seedTarget("", "gq", "EMIT INTO gq (k) VALUES (%d)")
	infoGSC := seedTarget("", "gsc", "")
	infoTC := seedTarget("acme", "tc", "EMIT INTO ts (k) VALUES (%d)")
	infoTQ := seedTarget("acme", "tq", "EMIT INTO tq (k) VALUES (%d)")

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
		if !slices.Equal(gotSeqs, wantSeqs) {
			t.Errorf("%q rows = %v, want %v", sql, gotSeqs, wantSeqs)
		}
		if occReads := tx.Reads(); len(occReads) != 0 {
			t.Errorf("%q recorded %d OCC reads (%+v), want 0", sql, len(occReads), occReads)
		}
	}

	tieOrder := func(info seedInfo) (asc, desc [2]uint64) {
		if bytes.Compare(info.evIDs[1][:], info.evIDs[2][:]) < 0 {
			return [2]uint64{2, 3}, [2]uint64{3, 2}
		}
		return [2]uint64{3, 2}, [2]uint64{2, 3}
	}

	for _, tc := range []struct {
		obj, typ string
		info     seedInfo
	}{
		{"gc", catalog.ObjectConsumer, infoGC},
		{"gq", catalog.ObjectQueue, infoGQ},
		{"gsc", catalog.ObjectSchedule, infoGSC},
	} {
		tieAsc, tieDesc := tieOrder(tc.info)
		ev2 := uuid.UUID(tc.info.evIDs[1]).String()
		t1 := tc.info.base.Add(time.Second).Format(time.RFC3339Nano)
		t2 := tc.info.base.Add(2 * time.Second).Format(time.RFC3339Nano)
		t4 := tc.info.base.Add(4 * time.Second).Format(time.RFC3339Nano)
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") ORDER BY _completed_at ASC", false, []uint64{1, tieAsc[0], tieAsc[1], 4}, explainExpect{tc.typ, tc.obj, nil, opt.None[bool]()})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _completed_at >= TIMESTAMP '"+t2+"' AND _completed_at < TIMESTAMP '"+t4+"' ORDER BY _completed_at", true, []uint64{tieAsc[0], tieAsc[1]}, explainExpect{tc.typ, tc.obj, []string{"_completed_at"}, opt.Some(true)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _event_id = UUID '"+ev2+"' ORDER BY _event_id", true, []uint64{2}, explainExpect{tc.typ, tc.obj, []string{"_event_id"}, opt.Some(false)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _completed_at BETWEEN TIMESTAMP '"+t1+"' AND TIMESTAMP '"+t2+"' ORDER BY _completed_at DESC", true, []uint64{tieDesc[0], tieDesc[1], 1}, explainExpect{tc.typ, tc.obj, []string{"_completed_at"}, opt.Some(true)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _completed_at > NULL ORDER BY _completed_at", true, []uint64{}, explainExpect{tc.typ, tc.obj, []string{"_completed_at"}, opt.Some(true)})
		checkExplainAndZeroOCC("", "SELECT _seq FROM completed_events("+tc.obj+") WHERE _deliver_count >= 1 ORDER BY _deliver_count DESC, _seq ASC", true, []uint64{1, 2, 3, 4}, explainExpect{tc.typ, tc.obj, nil, opt.Some(false)})
	}
	for _, tc := range []struct {
		obj, typ string
		info     seedInfo
	}{
		{"tc", catalog.ObjectConsumer, infoTC},
		{"tq", catalog.ObjectQueue, infoTQ},
	} {
		tieAsc, _ := tieOrder(tc.info)
		checkExplainAndZeroOCC("acme", "SELECT _seq FROM completed_events("+tc.obj+") ORDER BY ws, _completed_at", true, []uint64{1, tieAsc[0], tieAsc[1], 4}, explainExpect{tc.typ, tc.obj, nil, opt.Some(true)})
		checkExplainAndZeroOCC("acme", "SELECT _seq FROM completed_events("+tc.obj+") ORDER BY _completed_at DESC, _event_id ASC", true, []uint64{4, tieAsc[0], tieAsc[1], 1}, explainExpect{tc.typ, tc.obj, nil, opt.Some(false)})
	}

	// Narrowed-scan vs full-unnarrowed-scan duality across generated predicates.
	type completedRow struct {
		seq uint64
		id  [16]byte
		at  int64
	}
	queryRows := func(tenID, sql string, paginated bool) ([]completedRow, uint64) {
		t.Helper()
		tx := env.openDirectTx(t, tenID, tenID)
		defer func() { _ = tx.Close() }()
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		cat := tx.Catalog()
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{
			Scope:     bind.ScopeOf(resolveTen(tenID)),
			Query:     true,
			Paginated: paginated,
			ReadOnly:  true,
		})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		pl := plan.Build(bound.Statement)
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
		if occReads := tx.Reads(); len(occReads) != 0 {
			t.Errorf("%q recorded %d OCC reads (%+v), want 0", sql, len(occReads), occReads)
		}
		out := make([]completedRow, 0, len(res.Rows))
		for _, row := range res.Rows {
			out = append(out, completedRow{
				seq: row[0].AsUint64(),
				id:  [16]byte(row[1].AsUUID()),
				at:  row[2].AsTimestamp().Micros(),
			})
		}
		return out, acct.ScannedBytes()
	}

	rng := rand.New(rand.NewPCG(33, 2194))
	offsets := []time.Duration{-time.Microsecond, 0, time.Microsecond}
	for _, tc := range []struct {
		tenID, obj string
		info       seedInfo
	}{
		{"", "gc", infoGC},
		{"", "gq", infoGQ},
		{"", "gsc", infoGSC},
		{"acme", "tc", infoTC},
		{"acme", "tq", infoTQ},
	} {
		all, fullBytes := queryRows(tc.tenID, "SELECT _seq, _event_id, _completed_at FROM completed_events("+tc.obj+")", false)
		if len(all) != 4 {
			t.Fatalf("full scan of %s returned %d rows, want 4", tc.obj, len(all))
		}
		rowBytes := make(map[uint64]uint64, len(all))
		var sumRowBytes uint64
		for _, r := range all {
			ptRows, ptBytes := queryRows(tc.tenID, "SELECT _seq, _event_id, _completed_at FROM completed_events("+tc.obj+") WHERE _event_id = UUID '"+uuid.UUID(r.id).String()+"'", false)
			if len(ptRows) != 1 || ptRows[0].seq != r.seq {
				t.Fatalf("point lookup of %s seq=%d returned %+v", tc.obj, r.seq, ptRows)
			}
			rowBytes[r.seq] = ptBytes
			sumRowBytes += ptBytes
		}
		if sumRowBytes != fullBytes {
			t.Fatalf("%s sum of point-lookup bytes %d != full-scan bytes %d", tc.obj, sumRowBytes, fullBytes)
		}
		anchors := []time.Time{
			tc.info.base,
			tc.info.base.Add(time.Second),
			tc.info.base.Add(2 * time.Second),
			tc.info.base.Add(4 * time.Second),
			tc.info.base.Add(5 * time.Second),
		}
		pickTime := func() time.Time {
			return anchors[rng.IntN(len(anchors))].Add(offsets[rng.IntN(len(offsets))])
		}
		for i := range 30 {
			var conds []string
			var keep func(completedRow) bool
			keep = func(completedRow) bool { return true }
			andKeep := func(pred func(completedRow) bool) {
				prev := keep
				keep = func(r completedRow) bool { return prev(r) && pred(r) }
			}
			// scanKeep matches the rows that range narrowing itself must visit.
			// Only _event_id + optional time filter visits a different set (the single record).
			var pointSeq opt.Val[uint64]
			var isNullEmpty bool
			switch rng.IntN(4) {
			case 0:
				// Lower/upper time bounds with microsecond boundary offsets.
				if rng.IntN(2) == 0 {
					tLo := pickTime()
					loMicros := tLo.UnixMicro()
					if rng.IntN(2) == 0 {
						conds = append(conds, "_completed_at >= TIMESTAMP '"+tLo.Format(time.RFC3339Nano)+"'")
						andKeep(func(r completedRow) bool { return r.at >= loMicros })
					} else {
						conds = append(conds, "_completed_at > TIMESTAMP '"+tLo.Format(time.RFC3339Nano)+"'")
						andKeep(func(r completedRow) bool { return r.at > loMicros })
					}
				}
				if rng.IntN(2) == 0 {
					tHi := pickTime()
					hiMicros := tHi.UnixMicro()
					if rng.IntN(2) == 0 {
						conds = append(conds, "_completed_at <= TIMESTAMP '"+tHi.Format(time.RFC3339Nano)+"'")
						andKeep(func(r completedRow) bool { return r.at <= hiMicros })
					} else {
						conds = append(conds, "_completed_at < TIMESTAMP '"+tHi.Format(time.RFC3339Nano)+"'")
						andKeep(func(r completedRow) bool { return r.at < hiMicros })
					}
				}
			case 1:
				// BETWEEN (inclusive on both ends).
				tA, tB := pickTime(), pickTime()
				aMicros, bMicros := tA.UnixMicro(), tB.UnixMicro()
				conds = append(conds, "_completed_at BETWEEN TIMESTAMP '"+tA.Format(time.RFC3339Nano)+"' AND TIMESTAMP '"+tB.Format(time.RFC3339Nano)+"'")
				andKeep(func(r completedRow) bool { return r.at >= aMicros && r.at <= bMicros })
			case 2:
				// Point _event_id lookup, optionally combined with a time bound.
				evIdx := rng.IntN(4)
				ev := tc.info.evIDs[evIdx]
				pointSeq = opt.Some(uint64(evIdx + 1))
				conds = append(conds, "_event_id = UUID '"+uuid.UUID(ev).String()+"'")
				andKeep(func(r completedRow) bool { return r.id == ev })
				if rng.IntN(2) == 0 {
					tLo := pickTime()
					loMicros := tLo.UnixMicro()
					conds = append(conds, "_completed_at >= TIMESTAMP '"+tLo.Format(time.RFC3339Nano)+"'")
					andKeep(func(r completedRow) bool { return r.at >= loMicros })
				}
			case 3:
				// Exact timestamp equality or NULL comparison.
				if rng.IntN(3) == 0 {
					isNullEmpty = true
					conds = append(conds, "_completed_at > NULL")
					andKeep(func(completedRow) bool { return false })
				} else {
					tEq := pickTime()
					eqMicros := tEq.UnixMicro()
					conds = append(conds, "_completed_at = TIMESTAMP '"+tEq.Format(time.RFC3339Nano)+"'")
					andKeep(func(r completedRow) bool { return r.at == eqMicros })
				}
			}
			desc := rng.IntN(2) == 1
			orderSQL := "ORDER BY _completed_at ASC, _event_id ASC"
			if desc {
				orderSQL = "ORDER BY _completed_at DESC, _event_id DESC"
			}
			whereSQL := ""
			if len(conds) > 0 {
				whereSQL = "WHERE " + strings.Join(conds, " AND ") + " "
			}
			paginated := rng.IntN(2) == 1
			sql := "SELECT _seq, _event_id, _completed_at FROM completed_events(" + tc.obj + ") " + whereSQL + orderSQL
			got, gotBytes := queryRows(tc.tenID, sql, paginated)
			var want []completedRow
			var wantBytes uint64
			for _, r := range all {
				if keep(r) {
					want = append(want, r)
					wantBytes += rowBytes[r.seq]
				}
			}
			if isNullEmpty {
				wantBytes = 0
			} else if seq, isPoint := pointSeq.Get(); isPoint {
				wantBytes = rowBytes[seq]
			}
			if gotBytes != wantBytes {
				t.Fatalf("case %d %s (paginated=%v): scanned %d bytes, narrowed want %d bytes", i, sql, paginated, gotBytes, wantBytes)
			}
			slices.SortFunc(want, func(a, b completedRow) int {
				c := cmp.Or(cmp.Compare(a.at, b.at), bytes.Compare(a.id[:], b.id[:]))
				if desc {
					return -c
				}
				return c
			})
			var gotSeqs, wantSeqs []uint64
			for _, r := range got {
				gotSeqs = append(gotSeqs, r.seq)
			}
			for _, r := range want {
				wantSeqs = append(wantSeqs, r.seq)
			}
			if !slices.Equal(gotSeqs, wantSeqs) {
				t.Fatalf("case %d %s (paginated=%v): got seqs=%v, full-scan duality want=%v", i, sql, paginated, gotSeqs, wantSeqs)
			}
		}
	}
}
