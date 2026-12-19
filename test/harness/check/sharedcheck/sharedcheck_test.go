package sharedcheck_test

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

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
}

func TestReorderSharedCommitsRespectsLinearizationAndCycles(t *testing.T) {
	ds := ids.ShardID("shard-1")
	s := &sharedcheck.State{
		History: &checkcore.HistoryIndex{
			LSNs:     []logentry.LSN{1, 2, 3},
			ShardOf:  map[logentry.LSN]ids.ShardID{1: shardmap.GlobalID, 2: shardmap.GlobalID, 3: ds},
			CommitOp: map[logentry.LSN]int{},
		},
		Idempotency:      &checkcore.IdempotencyIndex{},
		SharedLinearize:  map[logentry.LSN]logentry.LSN{3: 1},
		ShardCausalFloor: map[logentry.LSN]logentry.LSN{},
		SharedSeen:       map[logentry.LSN]logentry.LSN{},
		MetaChanged:      map[logentry.LSN]*sharedcheck.ObjectScope{},
		CommitScope:      map[logentry.LSN]*sharedcheck.ObjectScope{},
		BeforeMeta:       map[logentry.LSN]logentry.LSN{},
	}
	got, ok := sharedcheck.ReorderSharedCommits(s, []logentry.LSN{1, 2, 3})
	if !ok || !slices.Equal(got, []logentry.LSN{1, 3, 2}) {
		t.Fatalf("ReorderSharedCommits = %v, %t; want [1 3 2], true", got, ok)
	}
	s.ShardCausalFloor[3] = 2
	if _, ok := sharedcheck.ReorderSharedCommits(s, []logentry.LSN{1, 2, 3}); ok {
		t.Fatal("expected cycle when causal floor conflicts with linearization upper bound")
	}
}
