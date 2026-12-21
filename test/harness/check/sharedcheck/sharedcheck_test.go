package sharedcheck_test

import (
	"iter"
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

type fakeSharedModel struct {
	checkcore.ModelView
	named   map[string]catalog.ObjectID
	rowIDs  map[catalog.ObjectID]bool
	tables  map[catalog.ObjectID]*catalog.Table
	version map[catalog.ObjectID]checkcore.TableVersionView
}

func (f fakeSharedModel) NamedTableIDs() iter.Seq[catalog.ObjectID] {
	return maps.Values(f.named)
}

func (f fakeSharedModel) TableIDs() iter.Seq[catalog.ObjectID] {
	return maps.Keys(f.rowIDs)
}

func (f fakeSharedModel) TableByID(id catalog.ObjectID) (catalog.Table, bool) {
	t := f.tables[id]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}

func (f fakeSharedModel) VersionOf(id catalog.ObjectID, _ logentry.LSN) (checkcore.TableVersionView, bool) {
	v, ok := f.version[id]
	return v, ok
}

func TestSharedAtIncludesEmptyNamedSharedAndExcludesDroppedName(t *testing.T) {
	emptyID := catalog.ObjectID(10)
	droppedID := catalog.ObjectID(20)
	emptyTbl := &catalog.Table{ID: emptyID, Shared: true}
	droppedTbl := &catalog.Table{ID: droppedID, Shared: true}
	model := fakeSharedModel{
		named:  map[string]catalog.ObjectID{"empty_shared": emptyID},
		rowIDs: map[catalog.ObjectID]bool{droppedID: true},
		tables: map[catalog.ObjectID]*catalog.Table{
			emptyID:   emptyTbl,
			droppedID: droppedTbl,
		},
		version: map[catalog.ObjectID]checkcore.TableVersionView{
			emptyID:   checkcore.NewTableVersionView(1, emptyTbl, nil, nil),
			droppedID: checkcore.NewTableVersionView(1, droppedTbl, nil, nil),
		},
	}
	got := sharedcheck.SharedAt(model, 1)
	if _, ok := got[emptyID]; !ok {
		t.Fatalf("SharedAt omitted active empty SHARED table %d: got %v", emptyID, got)
	}
	if _, ok := got[droppedID]; ok {
		t.Fatalf("SharedAt included dropped-name SHARED table %d: got %v", droppedID, got)
	}
}

func TestScopesOverlapAndStaticRefusal(t *testing.T) {
	tA := &sharedcheck.ObjectScope{Tables: map[string]bool{"a": true}}
	tB := &sharedcheck.ObjectScope{Tables: map[string]bool{"b": true}}
	all := &sharedcheck.ObjectScope{All: true}
	if sharedcheck.ScopesOverlap(tA, tB) {
		t.Error("disjoint table scopes should not overlap")
	}
	if !sharedcheck.ScopesOverlap(tA, tA) || !sharedcheck.ScopesOverlap(tA, all) || !sharedcheck.ScopesOverlap(nil, tB) {
		t.Error("identical, All, or nil scopes must overlap")
	}

	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	scopes := sharedcheck.TableScopes([][]syntax.Statement{
		{
			mustParse("CREATE TABLE g_tbl (k INT64, v INT64, PRIMARY KEY (k))"),
			mustParse("CREATE TABLE s_tbl (k INT64, v INT64, PRIMARY KEY (k)) SHARED"),
			mustParse("CREATE TABLE t_tbl (g h_tenant, k INT64, v INT64, PRIMARY KEY (k)) TENANT KEY (g)"),
		},
	})
	reqTn := &history.Request{Tenant: opt.Some("1"), Body: history.ExecuteTxRequest{}}
	if why, inv := sharedcheck.StaticRefusal(reqTn, []syntax.Statement{mustParse("UPDATE s_tbl SET v = 2 WHERE k = 1")}, scopes); why == "" || inv != "TX-3" {
		t.Errorf("tenanted write to SHARED = %q, %q; want TX-3", why, inv)
	}
	if why, inv := sharedcheck.StaticRefusal(reqTn, []syntax.Statement{mustParse("SELECT * FROM g_tbl")}, scopes); why == "" || inv != "TN-1" {
		t.Errorf("tenanted read of GLOBAL = %q, %q; want TN-1", why, inv)
	}
	if why, inv := sharedcheck.StaticRefusal(&history.Request{Body: history.QueryRequest{}}, []syntax.Statement{mustParse("CROSS TENANT SELECT * FROM g_tbl")}, scopes); why == "" || inv != "TX-3" {
		t.Errorf("CROSS TENANT read of GLOBAL = %q, %q; want TX-3", why, inv)
	}
	if why, inv := sharedcheck.StaticRefusal(reqTn, []syntax.Statement{mustParse("UPDATE t_tbl SET k = 2 WHERE k = 1")}, scopes); why == "" || inv != "TX-3" {
		t.Errorf("PK update = %q, %q; want TX-3", why, inv)
	}
	if why, inv := sharedcheck.StaticRefusal(reqTn, []syntax.Statement{mustParse("UPDATE t_tbl SET v = 2 WHERE k = 1 ORDER BY SWITCH $p1 DEFAULT 'a' WHEN 'a' THEN k ASC END")}, scopes); why == "" || inv != "TX-3" {
		t.Errorf("UPDATE ORDER BY SWITCH = %q, %q; want TX-3", why, inv)
	}
	if why, inv := sharedcheck.StaticRefusal(&history.Request{Body: history.ExecuteTxRequest{}}, []syntax.Statement{mustParse("DELETE FROM g_tbl WHERE k = 1 ORDER BY SWITCH $p1 DEFAULT 'a' WHEN 'a' THEN k ASC END")}, nil); why == "" || inv != "TX-3" {
		t.Errorf("DELETE ORDER BY SWITCH = %q, %q; want TX-3", why, inv)
	}
}

func TestReorderSharedCommitsRespectsLinearizationAndCycles(t *testing.T) {
	ds := ids.ShardID("shard-1")
	env := sharedcheck.Env{
		History: &checkcore.HistoryIndex{
			LSNs:     []logentry.LSN{1, 2, 3},
			ShardOf:  map[logentry.LSN]ids.ShardID{1: shardmap.GlobalID, 2: shardmap.GlobalID, 3: ds},
			CommitOp: map[logentry.LSN]int{},
		},
		Idempotency: &checkcore.IdempotencyIndex{},
	}
	tr := sharedcheck.NewTrackerFrom(sharedcheck.Seed{
		SharedLinearize: map[logentry.LSN]logentry.LSN{3: 1},
	})
	got, ok := sharedcheck.ReorderSharedCommits(&tr, env, []logentry.LSN{1, 2, 3})
	if !ok || !slices.Equal(got, []logentry.LSN{1, 3, 2}) {
		t.Fatalf("ReorderSharedCommits = %v, %t; want [1 3 2], true", got, ok)
	}
	tr.AdvanceShardMaxShared(ds, 2)
	tr.RecordShardCausalFloor(3, ds)
	if _, ok := sharedcheck.ReorderSharedCommits(&tr, env, []logentry.LSN{1, 2, 3}); ok {
		t.Fatal("expected cycle when causal floor conflicts with linearization upper bound")
	}
}
