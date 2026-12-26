//go:build osmiatest

package queryprocessor

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestBatchReleasesSeatBeforeBatchHoldAndOnRunError(t *testing.T) {
	t.Run("batch_hold_releases_seat", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
		batch(t, p,
			step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE out (id INT64, PRIMARY KEY (id))"),
		)
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

		testport.SetFault(testport.Disk, testport.BatchHold, true)
		t.Cleanup(func() { testport.SetFault(testport.Disk, testport.BatchHold, false) })

		var batchErr, queryErr error
		if err := testworkers.EachOn(2, 2, func(i int) error {
			if i == 0 {
				_, batchErr = p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
					step("SELECT count(*) FROM big"),
					step("INSERT INTO out (id) VALUES (1)"),
				}, nil, nil)
				return nil
			}
			waitCond(func() bool { return testport.Stalled(testport.Disk, testport.BatchHold) == 1 })
			if sn := pool.Snapshot(); sn.Running != 0 {
				testport.SetFault(testport.Disk, testport.BatchHold, false)
				return fmt.Errorf("seat still held while batch stalled in batch_hold: %+v", sn)
			}
			res := &queryRows{}
			queryErr = p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res)
			if queryErr == nil && (len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000) {
				queryErr = fmt.Errorf("unexpected count %v", res.Rows)
			}
			testport.SetFault(testport.Disk, testport.BatchHold, false)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if batchErr != nil {
			t.Fatalf("heavy batch err: %v", batchErr)
		}
		if queryErr != nil {
			t.Fatalf("heavy query while batch held in batch_hold err: %v", queryErr)
		}
		if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
		}
	})

	t.Run("run_error_releases_seat", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		pool := seats.NewPool(clk, 1)
		p, _ := startSeatedProcessor(t, clk, pool, 0, 0)
		batch(t, p,
			step("CREATE TABLE big (id INT64, grp INT64, payload STRING, PRIMARY KEY (id))"),
			step("CREATE TABLE out (id INT64, PRIMARY KEY (id))"),
		)
		batch(t, p, step("INSERT INTO out (id) VALUES (1)"))
		insertHeavyRows(t, p, tenant.Key{}, "big", 5000, 1)

		_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("SELECT count(*) FROM big"),
			step("INSERT INTO out (id) VALUES (1)"),
		}, nil, nil)
		if err == nil {
			t.Fatal("expected duplicate key error from batch")
		}
		if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
			t.Fatalf("seat snapshot after run error = %+v, want Running=0 Waiting=0", sn)
		}
		res := &queryRows{}
		if err := p.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM big", nil, res); err != nil {
			t.Fatalf("heavy query after errored batch failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0][0].AsInt64() != 5000 {
			t.Fatalf("heavy query count = %v, want 5000", res.Rows)
		}
	})
}
