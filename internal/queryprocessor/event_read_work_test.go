package queryprocessor

import (
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func seedEventLogFast(t *testing.T, p *Processor, clk *eventWallClock, tn tenant.Key, evName string, total int, baseTime time.Time) {
	t.Helper()
	const batchSize = 25
	for start := 0; start < total; start += batchSize {
		end := min(start+batchSize, total)
		clk.setWall(baseTime.Add(time.Duration(start+1) * time.Second))
		steps := make([]Step, 0, end-start)
		for i := start; i < end; i++ {
			steps = append(steps, Step{
				SQL:    "EMIT INTO " + evName + " (v) VALUES ($v)",
				Params: ParamMap{"v": {State: ParamValue, Value: types.Int64Value(int64(i + 1))}},
			})
		}
		if _, err := p.ExecuteTx(t.Context(), tn, steps, nil, nil); err != nil {
			t.Fatalf("seedEventLogFast %s[%d,%d): %v", evName, start, end, err)
		}
	}
}

func TestWorkSelectFromEventRangeFlatInTotalEvents(t *testing.T) {
	sizes := workmeter.Sizes{Small: 100, Large: 1000}

	setup := func(t *testing.T, n int) (*Processor, *workReadStorage, time.Time, time.Time) {
		t.Helper()
		clk := newEventWallClock(t0)
		p, _ := startEventProcessorWithClock(t, clk)
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE EVENT ev (v INT64)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		// Seed n events with 10 events cleanly inside [lo, hi): batch-emitting 10
		// events at windowTime gives a distinct EmittedAt window while keeping
		// MaxStampLead >= 0 exercised naturally!
		mid := n / 2
		seedEventLogFast(t, p, clk, tenant.Key{}, "ev", mid, t0)
		windowTime := t0.Add(time.Duration(n+100) * time.Second)
		clk.setWall(windowTime)
		winSteps := make([]Step, 10)
		for i := range 10 {
			winSteps[i] = Step{
				SQL:    "EMIT INTO ev (v) VALUES ($v)",
				Params: ParamMap{"v": {State: ParamValue, Value: types.Int64Value(int64(mid + i + 1))}},
			}
		}
		if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, winSteps, nil, nil); err != nil {
			t.Fatalf("seed window: %v", err)
		}
		seedEventLogFast(t, p, clk, tenant.Key{}, "ev", n-mid-10, windowTime.Add(10*time.Second))
		ws := &workReadStorage{Storage: p.storage}
		p.storage = ws
		return p, ws, windowTime, windowTime.Add(time.Second)
	}

	runQuery := func(t *testing.T, p *Processor, ws *workReadStorage, sql string, params ParamMap, pageSize uint32, warm bool) workReads {
		t.Helper()
		execOne := func() int {
			var sk rdSink
			var err error
			if pageSize > 0 {
				_, err = p.QueryPage(t.Context(), tenant.Key{}, sql, params, pageSize, "", &sk)
			} else {
				err = p.Query(t.Context(), tenant.Key{}, sql, params, &sk)
			}
			if err != nil {
				t.Fatalf("Query %q: %v", sql, err)
			}
			return len(sk.rows)
		}
		if warm {
			execOne()
		}
		ws.reset()
		rows := execOne()
		if rows != 10 {
			t.Fatalf("%q returned %d rows, want 10", sql, rows)
		}
		c := ws.counts()
		if c.total() == 0 || c.streamEvents == 0 {
			t.Fatalf("%q vacuous counts: %+v", sql, c)
		}
		return c
	}

	for _, mode := range []struct {
		name string
		warm bool
	}{{"cold", false}, {"warm", true}} {
		t.Run("unpaginated/"+mode.name+"/seq", func(t *testing.T) {
			kv := map[int]uint64{}
			seg := map[int]uint64{}
			for _, n := range []int{sizes.Small, sizes.Large} {
				p, ws, _, _ := setup(t, n)
				lo := n/2 + 1
				params := ParamMap{
					"lo": {State: ParamValue, Value: types.Uint64Value(uint64(lo))},
					"hi": {State: ParamValue, Value: types.Uint64Value(uint64(lo + 10))},
				}
				c := runQuery(t, p, ws, "SELECT _seq, v FROM ev WHERE _seq >= $lo AND _seq < $hi", params, 0, mode.warm)
				kv[n] = c.total()
				seg[n] = c.streamEvents
			}
			workmeter.Check(t, "kv_entries", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 { return kv[n] })
			workmeter.Check(t, "seg_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 { return seg[n] })
		})

		t.Run("unpaginated/"+mode.name+"/emitted_at", func(t *testing.T) {
			kv := map[int]uint64{}
			seg := map[int]uint64{}
			for _, n := range []int{sizes.Small, sizes.Large} {
				p, ws, lo, hi := setup(t, n)
				params := ParamMap{"lo": tsParam(t, lo), "hi": tsParam(t, hi)}
				c := runQuery(t, p, ws, "SELECT _seq, v FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi", params, 0, mode.warm)
				kv[n] = c.total()
				seg[n] = c.streamEvents
			}
			workmeter.Check(t, "kv_entries", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 { return kv[n] })
			workmeter.Check(t, "seg_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 { return seg[n] })
		})

		for _, dir := range []string{"ASC", "DESC"} {
			t.Run("paginated/"+mode.name+"/"+dir, func(t *testing.T) {
				kv := map[int]uint64{}
				seg := map[int]uint64{}
				for _, n := range []int{sizes.Small, sizes.Large} {
					p, ws, lo, hi := setup(t, n)
					params := ParamMap{"lo": tsParam(t, lo), "hi": tsParam(t, hi)}
					sql := "SELECT _seq, v FROM ev WHERE _emitted_at >= $lo AND _emitted_at < $hi ORDER BY _seq " + dir
					c := runQuery(t, p, ws, sql, params, 20, mode.warm)
					kv[n] = c.total()
					seg[n] = c.streamEvents
				}
				workmeter.Check(t, "seg_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 { return seg[n] })
				workmeter.Check(t, "index_probe_kv_reads", sizes, workmeter.Flat{Slack: 8}, func(n int) uint64 { return kv[n] })
			})
		}
	}
}

func TestWorkEventTenantsViewFlatInEventsPerTenant(t *testing.T) {
	sizes := workmeter.Sizes{Small: 20, Large: 200}

	measure := func(t *testing.T, eventsPerTenant int, warm bool) uint64 {
		t.Helper()
		clk := newEventWallClock(t0)
		p, _ := startEventProcessorWithClock(t, clk)
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
			step("CREATE TENANT TYPE tk AS STRING"),
			step("CREATE EVENT ev (tn tk, v INT64) TENANT KEY (tn)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		metaView, err := p.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		cat := catalog.Get(metaView.Get)
		ttTarget, found, err := cat.Name(catalog.PublicID, "tk")
		_ = metaView.Close()
		if err != nil || !found {
			t.Fatalf("lookup tenant type: found=%v err=%v", found, err)
		}
		typeID := ids.TenantTypeID(ttTarget.ID)
		for i := range 5 {
			tn, err := tenant.Parse(typeID, fmt.Sprintf("tenant-%d", i), "tenant")
			if err != nil {
				t.Fatal(err)
			}
			seedEventLogFast(t, p, clk, tn, "ev", eventsPerTenant, t0.Add(time.Duration(i*1000)*time.Second))
		}
		ws := &workReadStorage{Storage: p.storage}
		p.storage = ws
		run := func() int {
			var sk rdSink
			if err := p.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT * FROM system.event_tenants", nil, &sk); err != nil {
				t.Fatalf("Query system.event_tenants: %v", err)
			}
			return len(sk.rows)
		}
		if warm {
			run()
		}
		ws.reset()
		rows := run()
		if rows != 5 {
			t.Fatalf("system.event_tenants returned %d rows, want 5", rows)
		}
		c := ws.counts()
		if c.total() == 0 {
			t.Fatalf("vacuous 0 KV reads for system.event_tenants")
		}
		return c.total()
	}

	for _, mode := range []struct {
		name string
		warm bool
	}{{"cold", false}, {"warm", true}} {
		t.Run(mode.name, func(t *testing.T) {
			workmeter.Check(t, "kv_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				return measure(t, n, mode.warm)
			})
		})
	}
}
