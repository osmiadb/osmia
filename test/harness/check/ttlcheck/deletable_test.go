package ttlcheck

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestTTLCheckWallClockMovedLagAndStrictNotBefore(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	tbl := catalog.NewTable(50)
	idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
	mustCol(t, tbl, "row_exp", types.Of(types.Timestamp))
	mustCol(t, tbl, "col_exp", types.Of(types.Timestamp))
	valCol := mustCol(t, tbl, "val", types.Of(types.String))
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "row_exp"}})
	tbl.Columns[3].TTL = opt.Some(catalog.ColumnTTLSpec{Expr: catalog.Expression{SQL: "col_exp"}, SetExpr: catalog.Expression{SQL: "''"}})
	_ = valCol

	// Row expires at base+1h (older than 10s lag below base+2h), column expired at base-1h.
	// If the server evaluated at D = base+30m (when W = base+2h), only the column clears
	// and the row is NOT deleted yet.
	setup := func(t *testing.T, rowExp, colExp time.Time) (*Checker, []byte, []byte) {
		t.Helper()
		c := NewChecker(sqlmodel.DefaultTenantLayout(), true)
		if err := c.Observe(shardmap.MetaID, logentry.Entry{
			LSN: 1,
			Mutations: []logentry.Mutation{
				mustDescPut(t, tbl),
				mustNamePut(t, catalog.PublicID, "t_lag", catalog.KindTable, tbl.ID),
			},
		}, false); err != nil {
			t.Fatal(err)
		}
		rk, _, muts, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), makeTS(t, rowExp), makeTS(t, colExp), types.StringValue("keep"),
		})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: muts}, false); err != nil {
			t.Fatal(err)
		}
		_, updVal, _, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), makeTS(t, rowExp), makeTS(t, colExp), types.StringValue(""),
		})
		return c, rk, updVal
	}

	commitTime := base.Add(2 * time.Hour)

	t.Run("normal_life_rejects_lag_beyond_maxEvalTimeLag", func(t *testing.T) {
		c, rk, updVal := setup(t, base.Add(time.Hour), base.Add(-time.Hour))
		c.SetWallClockMoved(false)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: ids.StampOf(commitTime),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: rk, Value: updVal}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected JB-5 violation when lag exceeds maxEvalTimeLag in normal life")
		}
	})

	t.Run("wall_clock_moved_allows_lag_beyond_maxEvalTimeLag", func(t *testing.T) {
		c, rk, updVal := setup(t, base.Add(time.Hour), base.Add(-time.Hour))
		c.SetWallClockMoved(true)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: ids.StampOf(commitTime),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: rk, Value: updVal}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("violations = %+v, want none when wallClockMoved is true", f.Violations())
		}
	})

	t.Run("wall_clock_moved_still_rejects_delete_before_deadline", func(t *testing.T) {
		// Row deadline is base+3h > LeaderTime (base+2h): must still fail JB-5.
		c, rk, _ := setup(t, base.Add(3*time.Hour), base.Add(-time.Hour))
		c.SetWallClockMoved(true)
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: ids.StampOf(commitTime),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TableDelete{Key: rk}},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected JB-5 violation for row deleted before LeaderTime even when wallClockMoved is true")
		}
	})
}
