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

func TestTTLCheckRowDeleteBoundsAndRejectsPut(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	tbl := catalog.NewTable(50)
	idCol := mustCol(t, tbl, "id", types.Of(types.Int64))
	mustCol(t, tbl, "row_exp", types.Of(types.Timestamp))
	mustCol(t, tbl, "val", types.Of(types.String))
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{Expr: catalog.Expression{SQL: "row_exp"}})

	setup := func(t *testing.T, rowExp time.Time) (*Checker, []byte, []byte, []byte) {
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
		rk, _, muts, _, _, _, mapKey := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), makeTS(t, rowExp), types.StringValue("keep"),
		})
		if err := c.Observe(shardmap.GlobalID, logentry.Entry{LSN: 1, Mutations: muts}, false); err != nil {
			t.Fatal(err)
		}
		_, updVal, _, _, _, _, _ := rowEntryMuts(t, tbl, tenant.Key{}, 1, []types.Value{
			types.Int64Value(1), makeTS(t, rowExp), types.StringValue(""),
		})
		return c, rk, updVal, mapKey
	}

	commitTime := base.Add(2 * time.Hour)

	t.Run("delete_after_deadline_accepted", func(t *testing.T) {
		c, rk, _, mapKey := setup(t, base.Add(time.Hour))
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: ids.StampOf(commitTime),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) != 0 {
			t.Fatalf("violations = %+v, want none", f.Violations())
		}
	})

	t.Run("delete_before_deadline_rejected", func(t *testing.T) {
		c, rk, _, mapKey := setup(t, base.Add(3*time.Hour))
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: ids.StampOf(commitTime),
			TTLOrigin:  true,
			Mutations: []logentry.Mutation{
				logentry.TableDelete{Key: rk},
				logentry.TableDelete{Key: mapKey},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected JB-5 violation for row deleted before LeaderTime")
		}
	})

	t.Run("update_mutation_rejected", func(t *testing.T) {
		c, rk, updVal, _ := setup(t, base.Add(time.Hour))
		var f checkcore.Findings
		if err := c.CheckAndApply(&f, shardmap.GlobalID, 2, logentry.Entry{
			LeaderTime: ids.StampOf(commitTime),
			TTLOrigin:  true,
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: rk, Value: updVal}},
		}); err != nil {
			t.Fatal(err)
		}
		if !checkInv(&f, "JB-5", "only deletes rows") {
			t.Fatalf("violations = %+v, want JB-5 only deletes rows", f.Violations())
		}
	})
}
