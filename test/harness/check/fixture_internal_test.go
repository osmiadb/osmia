package check

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// The fixtures of testdata/scripts are the histories and the commits of
// runs of scripts of requests on a server, which the tests of the runs on a
// server in test/harness write (TestCheckScriptFixtures). The tests here
// check the parts of the checks that read them, which need no server.

// scriptFixture is the content of a fixture: the history of the run, its
// commits in the commit order, and the shard of each commit, or nil for a
// run on one shard.
type scriptFixture struct {
	History []history.Event              `json:"history"`
	Commits []history.Commit             `json:"commits"`
	ShardOf map[logentry.LSN]ids.ShardID `json:"shard_of,omitempty"`
}

// loadScript returns the operations, the commits, and the shards of the
// commits of the fixture name.
func loadScript(t *testing.T, name string) ([]history.Op, []history.Commit, map[logentry.LSN]ids.ShardID) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "scripts", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f scriptFixture
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatalf("the fixture %s: %v", name, err)
	}
	ops, err := history.Ops(f.History)
	if err != nil {
		t.Fatalf("the history of the fixture %s: %v", name, err)
	}
	return ops, f.Commits, f.ShardOf
}

// TestSharedLinearizeAcrossUnrelatedMetaDDL verifies that a tenanted
// Transaction reading a SHARED table whose Data Shard synced an unrelated Meta
// DDL before commit while a concurrent Shard 0 update committed in the prior
// epoch linearizes cleanly before the Shard 0 update (and passes checkSerial),
// while rejecting TX-3 if the Meta DDL touched the SHARED table, if the Meta
// DDL finished before the Transaction started, or if the Shard 0 update
// finished before the Transaction started.
func TestSharedLinearizeAcrossUnrelatedMetaDDL(t *testing.T) {
	i, s := history.Int64Value, history.StringValue

	ops, commits, shardOf := loadScript(t, "shared_linearize_meta_ddl")

	// Build a history with Op 4 returning the pre-G1 sh_cfg row [1, 20, "init"]
	// and configurable [Invoked, Ended] intervals for G1 (op 2), M2 (op 3), D1 (op 4).
	withSchedule := func(g1Inv, g1End, m2Inv, m2End, d1Inv, d1End int) []history.Op {
		mut := slices.Clone(ops)
		mut[0].Invoked, mut[0].Ended = 0, 2
		mut[1].Invoked, mut[1].Ended = 4, 6
		mut[2].Invoked, mut[2].Ended = g1Inv, g1End
		mut[3].Invoked, mut[3].Ended = m2Inv, m2End
		d1 := mut[4]
		d1.Invoked, d1.Ended = d1Inv, d1End
		res := slices.Clone(d1.Response.Results)
		res[0] = history.StepResult{
			MatchedCount: res[0].MatchedCount,
			ChangedCount: res[0].ChangedCount,
			Columns:      res[0].Columns,
			Rows:         [][]history.Value{{i(1), i(20), s("init")}},
		}
		d1.Response = &history.Response{Results: res}
		mut[4] = d1
		return mut
	}

	t.Run("concurrent_unrelated_meta_ddl", func(t *testing.T) {
		// G1 [10..40], D1 [15..35], M2 [20..30]: all three overlap, M2 only
		// alters unrelated table alta. D1 linearizes at G0 before G1.
		validOps := withSchedule(10, 40, 20, 30, 15, 35)
		c, err := TransactionsOnShards(validOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Violations()) > 0 {
			t.Fatalf("valid cross-unrelated-Meta-DDL SHARED race falsely rejected: %v", c.Violations())
		}
		g0LSN := c.idem.Committed(1)[0]
		d1LSN := c.idem.Committed(4)[0]
		if got, _ := c.shared.SharedLinearizeAt(d1LSN); got != g0LSN {
			t.Fatalf("sharedLinearize[D1=%d] = %d, want G0=%d", d1LSN, got, g0LSN)
		}
	})

	t.Run("unrelated_meta_ddl_finished_before_tx_while_shard0_concurrent", func(t *testing.T) {
		// Run an INSERT ... SELECT FROM sh_cfg batch (no standalone SELECT) so
		// D1 writes seen_v = 20 directly to its WAL entry, then place G1 before
		// unrelated M2 and D1 after M2. With M2 [11..14] finished before
		// D1 [15..35] while G1 [10..40] overlapped both, M2 -> D1 -> G1 is
		// strictly serializable and passes both checkTransactionsMulti and
		// checkSerial; whereas G1 [10..12] -> M2 [13..14] -> D1 [15..35] fails
		// with TX-3.
		isOps, isCommits, isShardOf := loadScript(t, "shared_linearize_insert_select")
		// Re-order commits into [M1, G0, G1, M2, D1] (re-assigning global LSNs)
		// to match buildEpochCommits when G1 commits in V1 and D1 commits in V2.
		c0, err := TransactionsOnShards(isOps, isCommits, isShardOf)
		if err != nil {
			t.Fatal(err)
		}
		d1OrigLSN := c0.idem.Committed(2)[0]
		g1OrigLSN := c0.idem.Committed(3)[0]
		m2OrigLSN := c0.idem.Committed(4)[0]
		byLSN := make(map[logentry.LSN]history.Commit, len(isCommits))
		for _, cm := range isCommits {
			byLSN[cm.LSN] = cm
		}
		var rawOrder []logentry.LSN
		for _, cm := range isCommits {
			if cm.LSN == d1OrigLSN || cm.LSN == g1OrigLSN || cm.LSN == m2OrigLSN {
				continue
			}
			rawOrder = append(rawOrder, cm.LSN)
		}
		rawOrder = append(rawOrder, g1OrigLSN, m2OrigLSN, d1OrigLSN)
		reCommits := make([]history.Commit, len(rawOrder))
		reShardOf := make(map[logentry.LSN]ids.ShardID, len(rawOrder))
		for idx, origLSN := range rawOrder {
			newLSN := logentry.LSN(idx + 1)
			reCommits[idx] = history.Commit{LSN: newLSN, Data: byLSN[origLSN].Data}
			reShardOf[newLSN] = isShardOf[origLSN]
		}
		setSched := func(g1Inv, g1End, m2Inv, m2End, d1Inv, d1End int) []history.Op {
			mut := slices.Clone(isOps)
			mut[0].Invoked, mut[0].Ended = 0, 2
			mut[1].Invoked, mut[1].Ended = 4, 6
			mut[2].Invoked, mut[2].Ended = d1Inv, d1End
			mut[3].Invoked, mut[3].Ended = g1Inv, g1End
			mut[4].Invoked, mut[4].Ended = m2Inv, m2End
			return mut
		}
		validOps := setSched(10, 40, 11, 14, 15, 35)
		c, err := TransactionsOnShards(validOps, reCommits, reShardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Violations()) > 0 {
			t.Fatalf("valid M2 -> D1 -> G1 schedule falsely rejected: %v", c.Violations())
		}
		// Real-time chain G1 [10..12] -> M2 [13..14] -> D1 [15..35] must still fail TX-3.
		badOps := setSched(10, 12, 13, 14, 15, 35)
		cBad, err := TransactionsOnShards(badOps, reCommits, reShardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(cBad.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 for real-time chain G1 -> M2 -> D1, got %v", cBad.Violations())
		}
	})

	t.Run("realtime_chain_g1_before_m2_before_d1", func(t *testing.T) {
		// G1 [10..12] finished before M2 [13..14], which finished before D1 [15..35].
		badOps := withSchedule(10, 12, 13, 14, 15, 35)
		c, err := TransactionsOnShards(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 for real-time chain G1 -> M2 -> D1, got %v", c.Violations())
		}
	})

	t.Run("shard0_update_finished_before_tx_started", func(t *testing.T) {
		// G1 [10..14] finished before D1 [15..35] started.
		badOps := withSchedule(10, 14, 20, 30, 15, 35)
		c, err := TransactionsOnShards(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 when Shard 0 update finished before tx started, got %v", c.Violations())
		}
	})

	t.Run("meta_ddl_touches_shared_table", func(t *testing.T) {
		tOps, tCommits, tShardOf := loadScript(t, "shared_linearize_touch")
		mut := slices.Clone(tOps)
		mut[0].Invoked, mut[0].Ended = 0, 2
		mut[1].Invoked, mut[1].Ended = 4, 6
		mut[2].Invoked, mut[2].Ended = 10, 40
		mut[3].Invoked, mut[3].Ended = 20, 30
		d1 := mut[4]
		d1.Invoked, d1.Ended = 15, 35
		res := slices.Clone(d1.Response.Results)
		res[0] = history.StepResult{
			MatchedCount: res[0].MatchedCount,
			ChangedCount: res[0].ChangedCount,
			Columns:      res[0].Columns,
			Rows:         [][]history.Value{{i(1), i(20), s("init")}},
		}
		d1.Response = &history.Response{Results: res}
		mut[4] = d1
		c, err := TransactionsOnShards(mut, tCommits, tShardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 when Meta DDL touches sh_cfg, got %v", c.Violations())
		}
	})

	t.Run("meta_schema_cycle_rejected_by_reorder", func(t *testing.T) {
		// G1 touches alta (before M2 alters alta) -> G1 -> M2.
		// D0 on tenant-1 starts after M2 ended -> M2 -> D0 -> D1 (same shard).
		// D1 linearizes before G1 -> D1 -> G1, forming cycle G1 -> M2 -> D0 -> D1 -> G1.
		sm := shardmap.Default()
		s1 := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "tenant-1")
		const (
			lsnM1 logentry.LSN = 1
			lsnG0 logentry.LSN = 2
			lsnG1 logentry.LSN = 3
			lsnM2 logentry.LSN = 4
			lsnD0 logentry.LSN = 5
			lsnD1 logentry.LSN = 6
		)
		synOps := []history.Op{
			{ID: 1, Invoked: 0, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			{ID: 2, Invoked: 4, Ended: 6, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			{ID: 3, Invoked: 10, Ended: 40, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			{ID: 4, Invoked: 12, Ended: 18, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			{ID: 5, Invoked: 20, Ended: 22, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-1"), Body: history.ExecuteTxRequest{}}},
			{ID: 6, Invoked: 15, Ended: 35, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-1"), Body: history.TransactionRequest{}}},
		}
		idem := idempotency.NewTracker(6)
		idem.Index().Group = []int{-1, -1, -1, -1, -1, -1}
		idem.Index().Marker = []int64{1, 2, 3, 4, 5, 6}
		for opIdx, lsn := range []logentry.LSN{lsnM1, lsnG0, lsnG1, lsnM2, lsnD0, lsnD1} {
			idem.RecordCommit(lsn, opt.None[idempotency.CommitClock]())
			idem.RecordMarkerCommit(synOps, lsn, opIdx)
		}
		c := &TxChecker{
			ops:        synOps,
			idem:       idem,
			model:      txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
			multiShard: true,
			shardOf: map[logentry.LSN]ids.ShardID{
				lsnM1: ids.ShardID(string(shardmap.MetaID)), lsnG0: ids.ShardID(string(shardmap.GlobalID)), lsnG1: ids.ShardID(string(shardmap.GlobalID)),
				lsnM2: ids.ShardID(string(shardmap.MetaID)), lsnD0: s1, lsnD1: s1,
			},
			shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
				MetaLSNs: []logentry.LSN{lsnM1, lsnM2},
				MetaChanged: map[logentry.LSN]*objectScope{
					lsnM1: {Tables: map[string]bool{"sh_cfg": true, "tn_sh_out": true, "alta": true}},
					lsnM2: {Tables: map[string]bool{"alta": true}},
				},
				CommitScope: map[logentry.LSN]*objectScope{
					lsnG0: {Tables: map[string]bool{"sh_cfg": true}},
					lsnG1: {Tables: map[string]bool{"sh_cfg": true, "alta": true}},
					lsnD0: {Tables: map[string]bool{"tn_sh_out": true}},
					lsnD1: {Tables: map[string]bool{"sh_cfg": true, "tn_sh_out": true}},
				},
				SharedLinearize: map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
				SharedSeen:      map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
			}),
		}
		if _, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs()); ok {
			t.Fatalf("reorderSharedCommits accepted cycle G1 -> M2 -> D0 -> D1 -> G1")
		}
		// Removing alta from G1's scope breaks the G1 -> M2 edge so M2 -> D0 -> D1 -> G1 is valid.
		c.shared.RecordCommitScope(lsnG1, &objectScope{Tables: map[string]bool{"sh_cfg": true}})
		order, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs())
		if !ok {
			t.Fatalf("reorderSharedCommits rejected valid acyclic order after removing alta from G1")
		}
		if slices.Index(order, lsnD1) >= slices.Index(order, lsnG1) {
			t.Fatalf("expected D1 before G1 in reordered commits, got %v", order)
		}
		if slices.Index(order, lsnM2) >= slices.Index(order, lsnD0) {
			t.Fatalf("expected M2 before D0 in reordered commits, got %v", order)
		}
	})
}

// sharedRenameSchedule returns the operations and the commits of the
// fixture of the script of reads of a SHARED table across a rename: the
// setup, the operations of the prelude, G0, the readers, G1, and M2, which
// renames the column seen_v that the readers write, or the table sh_cfg
// that they read or its column v.
// The readers commit after G1 and M2, in their order, and the intervals of
// G1, M2, and of each reader are given. The readers read the state of
// sh_cfg that G0 wrote.
func sharedRenameSchedule(t *testing.T, fixture string, g1, m2 [2]int, readers ...[2]int) ([]history.Op, []history.Commit, map[logentry.LSN]ids.ShardID) {
	t.Helper()
	ops, commits, shardOf := loadScript(t, fixture)
	first := len(ops) - 2 - len(readers)
	c0, err := TransactionsOnShards(ops, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	last := map[logentry.LSN]bool{}
	var moved []history.Commit
	for k := range readers {
		lsn := c0.idem.Committed(first + k)[0]
		last[lsn] = true
		moved = append(moved, commits[slices.IndexFunc(commits, func(cm history.Commit) bool { return cm.LSN == lsn })])
	}
	order := append(slices.DeleteFunc(slices.Clone(commits), func(cm history.Commit) bool { return last[cm.LSN] }), moved...)
	re := make([]history.Commit, len(order))
	reShard := map[logentry.LSN]ids.ShardID{}
	for k, cm := range order {
		lsn := logentry.LSN(k + 1)
		re[k] = history.Commit{LSN: lsn, Data: cm.Data}
		reShard[lsn] = shardOf[cm.LSN]
	}
	mut := slices.Clone(ops)
	for k := range first - 1 {
		mut[k].Invoked, mut[k].Ended = k, k+1
	}
	mut[first-1].Invoked, mut[first-1].Ended = 4, 6
	for k, run := range readers {
		mut[first+k].Invoked, mut[first+k].Ended = run[0], run[1]
	}
	n := first + len(readers)
	mut[n].Invoked, mut[n].Ended = g1[0], g1[1]
	mut[n+1].Invoked, mut[n+1].Ended = m2[0], m2[1]
	return mut, re, reShard
}

// sharedRead returns an edit of the operations that makes the result of the
// statement step of operation op return the row row of sh_cfg.
func sharedRead(op, step int, row ...history.Value) func([]history.Op) {
	return func(ops []history.Op) {
		res := slices.Clone(ops[op].Response.Results)
		res[step].Rows = [][]history.Value{row}
		resp := *ops[op].Response
		resp.Results = res
		ops[op].Response = &resp
	}
}

// TestSharedReadAcrossRenameLinearizesAtAnEarlierShard0State checks a
// Transaction D1 on a Data Shard that reads the SHARED table sh_cfg at the
// state of G0 and writes the column seen_v of tn_sh_out, while G1 updates
// sh_cfg and M2 renames seen_v, sh_cfg, or the column v of sh_cfg that D1
// reads. D1 commits after both with the names of its snapshot: the checks
// run it in the names of the state before its entry on the state of G0,
// which is a Shard 0 state of the catalog of the snapshot before M2, and
// read the rows of G0 by the ID of sh_cfg in the columns of that state.
// Across the rename of seen_v, D1 comes after M2 in the names after it.
// Across a rename of sh_cfg, G1 comes before M2, which changes sh_cfg, so
// D1, which comes before G1, comes before M2 with its own statements.
// When M2 ends before D1 starts, D1 bound its names after M2, when G1 ends
// before D1 starts, D1 cannot read the state of G0, and no state has the
// value 99 that D1 read: each is a violation of TX-3. The same holds when
// the tenant table tn_item links to sh_cfg, and D1 reads sh_cfg, or reads
// it through the link: the later name of sh_cfg that M2 gives it names a
// SHARED table that D1 reads, and the definition of tn_item that M2 writes
// with that name changes nothing that D1 reads, so neither is an object of
// D1 that M2 changes.
func TestSharedReadAcrossRenameLinearizesAtAnEarlierShard0State(t *testing.T) {
	for _, f := range []struct {
		fixture string
		// step is the statement of D1 that names what M2 renames, and name
		// the new name, or "" when D1 comes before M2 with its own
		// statements.
		step int
		name string
	}{
		{"shared_rename_column", 1, `"seen_w"`},
		{"shared_rename_shared_column", 0, ""},
		{"shared_rename_shared_table", 0, ""},
		{"shared_rename_linked_table", 0, ""},
		{"shared_rename_linked_path", 0, ""},
	} {
		t.Run(f.fixture, func(t *testing.T) {
			ops, commits, shardOf := sharedRenameSchedule(t, f.fixture, [2]int{10, 40}, [2]int{20, 30}, [2]int{15, 35})
			c, err := TransactionsOnShards(ops, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			if len(c.Violations()) > 0 {
				t.Fatalf("D1 across the rename, which read the state of G0, is reported: %v", c.Violations())
			}
			n := len(ops)
			g0, d1 := c.idem.Committed(n - 4)[0], c.idem.Committed(n - 3)[0]
			if got := c.shared.SharedSeenAt(d1); got != g0 {
				t.Fatalf("D1 at LSN %d read sh_cfg at LSN %d, want G0 at LSN %d", d1, got, g0)
			}
			order, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs())
			if !ok {
				t.Fatal("the commits have no serial order")
			}
			m2 := c.idem.Committed(n - 1)[0]
			steps, bound := c.idem.BoundSteps(d1)
			if f.name == "" {
				if bound || slices.Index(order, d1) > slices.Index(order, m2) {
					t.Fatalf("D1 runs as %v after M2 in %v, want its own statements before M2", steps, order)
				}
			} else if len(steps) <= f.step || !strings.Contains(steps[f.step].SQL, f.name) || slices.Index(order, d1) < slices.Index(order, m2) {
				t.Fatalf("D1 runs as %v in %v in the serial run, want %s in statement %d after M2", steps, order, f.name, f.step)
			}
			bogus := sharedRead(n-3, 0, history.Int64Value(1), history.Int64Value(99), history.StringValue("init"))
			for _, bad := range []struct {
				name       string
				g1, m2, d1 [2]int
				edit       func([]history.Op)
			}{
				{"M2 ended before D1 started", [2]int{10, 40}, [2]int{11, 14}, [2]int{15, 35}, nil},
				{"G1 ended before D1 started", [2]int{10, 14}, [2]int{20, 30}, [2]int{15, 35}, nil},
				{"D1 read a value of no state", [2]int{10, 40}, [2]int{20, 30}, [2]int{15, 35}, bogus},
			} {
				t.Run(bad.name, func(t *testing.T) {
					ops, commits, shardOf := sharedRenameSchedule(t, f.fixture, bad.g1, bad.m2, bad.d1)
					if bad.edit != nil {
						bad.edit(ops)
					}
					c, err := TransactionsOnShards(ops, commits, shardOf)
					if err != nil {
						t.Fatal(err)
					}
					if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
						t.Fatalf("got %v, want TX-3", c.Violations())
					}
				})
			}
		})
	}
}

// TestSharedReadsOfOneShardAcrossRenameLinearizeBeforeIt checks two
// Transactions D0 and D1 on one Data Shard that both read sh_cfg at the
// state of G0, and commit in that order after G1, which updates sh_cfg, and
// M2, which renames sh_cfg or its column v. Both come before G1, and so
// before M2, with their own statements: D0, which the order of the shard
// puts before D1, comes before M2 too, and so does not hold D1 after M2.
// When D0 read the state of G1, D0 comes after G1 and D1 before it, and
// when M2 ended before D0 started, D0 comes after M2: each is a violation
// of TX-3, as the order of the shard puts D0 before D1.
func TestSharedReadsOfOneShardAcrossRenameLinearizeBeforeIt(t *testing.T) {
	i, s := history.Int64Value, history.StringValue
	for _, fixture := range []string{"shared_rename_two_shared_column", "shared_rename_two_shared_table"} {
		t.Run(fixture, func(t *testing.T) {
			ops, commits, shardOf := sharedRenameSchedule(t, fixture, [2]int{10, 40}, [2]int{20, 30}, [2]int{12, 32}, [2]int{15, 35})
			c, err := TransactionsOnShards(ops, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			if len(c.Violations()) > 0 {
				t.Fatalf("D0 and D1 across the rename, which read the state of G0, are reported: %v", c.Violations())
			}
			g0, d0, d1, m2 := c.idem.Committed(1)[0], c.idem.Committed(2)[0], c.idem.Committed(3)[0], c.idem.Committed(5)[0]
			if c.shardOf[d0] != c.shardOf[d1] {
				t.Fatalf("D0 commits on %s and D1 on %s, want one Data Shard", c.shardOf[d0], c.shardOf[d1])
			}
			order, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), c.idem.LSNs())
			if !ok {
				t.Fatal("the commits have no serial order")
			}
			for _, d := range []logentry.LSN{d0, d1} {
				if got := c.shared.SharedSeenAt(d); got != g0 {
					t.Fatalf("the commit at LSN %d read sh_cfg at LSN %d, want G0 at LSN %d", d, got, g0)
				}
				if steps, bound := c.idem.BoundSteps(d); bound || slices.Index(order, d) > slices.Index(order, m2) {
					t.Fatalf("the commit at LSN %d runs as %v in %v, want its own statements before M2", d, steps, order)
				}
			}
			for _, bad := range []struct {
				name   string
				m2, d0 [2]int
				edit   func([]history.Op)
			}{
				{"D0 read the state of G1", [2]int{20, 30}, [2]int{12, 32}, sharedRead(2, 0, i(1), i(21), s("t4"))},
				{"M2 ended before D0 started", [2]int{10, 11}, [2]int{12, 32}, nil},
			} {
				t.Run(bad.name, func(t *testing.T) {
					ops, commits, shardOf := sharedRenameSchedule(t, fixture, [2]int{10, 40}, bad.m2, bad.d0, [2]int{15, 35})
					if bad.edit != nil {
						bad.edit(ops)
					}
					c, err := TransactionsOnShards(ops, commits, shardOf)
					if err != nil {
						t.Fatal(err)
					}
					if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
						t.Fatalf("got %v, want TX-3", c.Violations())
					}
				})
			}
		})
	}
}

// TestSharedLinearizeNominalTypeScope verifies that CREATE TYPE / DROP TYPE
// are tracked in objectScope.types so commits and read-only ops referencing a
// nominal type via CAST or unnest column annotations do not reorder across its
// DDL.
func TestSharedLinearizeNominalTypeScope(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		return p.Statement
	}

	ops, commits, shardOf := loadScript(t, "shared_linearize_nominal_type")

	// Real CREATE TYPE and DROP TYPE commits must both record nom_v in metaChanged.types.
	cClean, err := TransactionsOnShards(ops, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if len(cClean.Violations()) > 0 {
		t.Fatalf("clean nominal type script violations: %v", cClean.Violations())
	}
	g0LSN := cClean.idem.Committed(1)[0]
	createTypeLSN := cClean.idem.Committed(3)[0]
	dropTypeLSN := cClean.idem.Committed(4)[0]
	metaChanged := cClean.shared.CopyMetaChanged()
	if !metaChanged[createTypeLSN].Types["nom_v"] {
		t.Fatalf("CREATE TYPE metaChanged[%d].Types = %v, want nom_v", createTypeLSN, metaChanged[createTypeLSN].Types)
	}
	if !metaChanged[dropTypeLSN].Types["nom_v"] {
		t.Fatalf("DROP TYPE metaChanged[%d].Types = %v, want nom_v", dropTypeLSN, metaChanged[dropTypeLSN].Types)
	}

	// Verify CAST and nested unnest column annotations record nom_v in
	// objectScope.types and block sharedCommitCandidates from crossing
	// CREATE TYPE nom_v.
	readCast := parseStmt("SELECT k, CAST(v AS nom_v) FROM sh_cfg WHERE k = 1")
	readUnnest := parseStmt("SELECT u.x FROM unnest($p1) AS u(x Nullable(Array(nom_v)))")
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "tenant-1")
	d1LSN := createTypeLSN + 1
	for _, tc := range []struct {
		name string
		stmt syntax.Statement
	}{
		{"cast", readCast},
		{"unnest_nested_type", readUnnest},
	} {
		t.Run("commit_scope_"+tc.name, func(t *testing.T) {
			probeOps := []history.Op{{ID: 1, Request: &history.Request{Tenant: opt.Some("tenant-1"), Body: history.TransactionRequest{}}}}
			probes := probecheck.NewChecker(1)
			probes.Statements()[0] = []syntax.Statement{tc.stmt}
			probe := &TxChecker{
				ops:        probeOps,
				probes:     probes,
				idem:       idempotency.NewTracker(1),
				model:      cClean.model,
				multiShard: true,
				shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
					MetaLSNs:     []logentry.LSN{cClean.idem.Committed(0)[0], createTypeLSN},
					Shard0LSNs:   cClean.shared.Shard0LSNs(),
					MaxSharedLSN: map[ids.ShardID]logentry.LSN{s1: g0LSN},
					MetaChanged:  metaChanged,
				}),
			}
			sc := sharedcheck.ExtractOpScope(probe.sharedEnv(), 0)
			if sc.All || !sc.Types["nom_v"] {
				t.Fatalf("extractOpScope(%s) = %+v, want Types[nom_v]=true and All=false", tc.name, sc)
			}
			probe.shared.RecordCommitScope(d1LSN, sc)
			cands := sharedcheck.SharedCommitCandidates(&probe.shared, s1, d1LSN)
			for _, cand := range cands {
				if cand < createTypeLSN {
					t.Fatalf("sharedCommitCandidates allowed s0=%d < CREATE TYPE LSN %d for %s (cands=%v)", cand, createTypeLSN, tc.name, cands)
				}
			}
			// Without nom_v in the commit scope, G0 (< createTypeLSN) is allowed.
			probe.shared.RecordCommitScope(d1LSN, &objectScope{Tables: map[string]bool{"sh_cfg": true}})
			if !slices.Contains(sharedcheck.SharedCommitCandidates(&probe.shared, s1, d1LSN), g0LSN) {
				t.Fatalf("expected G0=%d in candidates when commit does not reference nom_v", g0LSN)
			}
		})
	}

	// Verify reorderedReadSlots treats CREATE TYPE / DROP TYPE as relevant for
	// read-only ops referencing nom_v in CAST or nested unnest column types.
	for _, tc := range []struct {
		name string
		stmt syntax.Statement
	}{
		{"cast", readCast},
		{"unnest_nested_type", readUnnest},
	} {
		t.Run("reorderedReadSlots_"+tc.name, func(t *testing.T) {
			const (
				lsnM1     logentry.LSN = 1
				lsnCreate logentry.LSN = 2
				lsnDrop   logentry.LSN = 3
			)
			m := txmodel.NewModel(sqlmodel.DefaultTenantLayout())
			applyVersionsFixture(t, m, map[string][]*txmodel.TableVersion{"sh_cfg": {{LSN: lsnM1, Table: nil, Rows: nil}}})
			roOps := []history.Op{
				{ID: 1, Invoked: 0, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
				{ID: 2, Invoked: 4, Ended: 6, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
				{ID: 3, Invoked: 20, Ended: 22, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
				{ID: 4, Invoked: 10, Ended: 12, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			}
			idem := idempotency.NewTracker(4)
			idem.Index().Group = []int{-1, -1, -1, -1}
			for opIdx, lsn := range []logentry.LSN{lsnM1, lsnCreate, lsnDrop} {
				idem.RecordCommit(lsn, opt.None[idempotency.CommitClock]())
				idem.RecordMarkerCommit(roOps, lsn, opIdx)
			}
			probes := probecheck.NewChecker(4)
			probes.Statements()[3] = []syntax.Statement{tc.stmt}
			rc := &TxChecker{
				ops:        roOps,
				idem:       idem,
				probes:     probes,
				model:      m,
				multiShard: true,
				shardOf:    map[logentry.LSN]ids.ShardID{lsnM1: ids.ShardID(string(shardmap.MetaID)), lsnCreate: ids.ShardID(string(shardmap.MetaID)), lsnDrop: ids.ShardID(string(shardmap.MetaID))},
				shared: sharedcheck.NewTrackerFrom(sharedcheck.Seed{
					MetaLSNs: []logentry.LSN{lsnM1, lsnCreate, lsnDrop},
					MetaChanged: map[logentry.LSN]*objectScope{
						lsnM1:     {Tables: map[string]bool{"sh_cfg": true}},
						lsnCreate: {Types: map[string]bool{"nom_v": true}},
						lsnDrop:   {Types: map[string]bool{"nom_v": true}},
					},
				}),
			}
			slots := sharedcheck.ReorderedReadSlots(&rc.shared, rc.sharedEnv(), 3, []observation{{Spec: readSpec{Tables: []string{"sh_cfg"}}}}, rc.idem.LSNs(), []int{0, 1, 2})
			// Must require slot >= 2 (after lsnCreate, which ended at 6 <= 10) and
			// cap before lsnDrop (started at 20 > 12), yielding only slot 2.
			if !slices.Equal(slots, []int{2}) {
				t.Fatalf("reorderedReadSlots = %v, want [2] (bounded by CREATE TYPE and DROP TYPE)", slots)
			}
		})
	}
}

func TestMatchCrossTenantInFindsWideWindowPivotMatch(t *testing.T) {
	sm := shardmap.Default()
	// Pick 4 distinct tenants mapping to 4 distinct Data Shards.
	byShard := map[string]string{}
	for idx := range 200 {
		tn := fmt.Sprintf("tenant-%d", idx)
		sid := sm.ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn)
		if _, ok := byShard[string(sid)]; !ok {
			byShard[string(sid)] = tn
		}
		if len(byShard) == 4 {
			break
		}
	}
	if len(byShard) < 4 {
		t.Fatal("failed to find 4 distinct shards")
	}
	shards := make([]string, 0, 4)
	for sid := range byShard {
		shards = append(shards, sid)
	}
	slices.Sort(shards)

	// Start from a real setup commit containing tn0 schema, then append
	// 11 distinct versions per shard (> 10^4 > 4096 total combinations).
	setupOps, setupCommits, _ := loadScript(t, "cross_tenant_setup")

	setupShardOf := make(map[logentry.LSN]ids.ShardID, len(setupCommits))
	for _, cm := range setupCommits {
		setupShardOf[cm.LSN] = ids.ShardID(string(shardmap.MetaID))
	}
	c, err := TransactionsOnShards(setupOps, setupCommits, setupShardOf)
	if err != nil {
		t.Fatal(err)
	}
	c.ops = append(slices.Clone(c.ops), history.Op{
		ID:       99,
		Worker:   0,
		Invoked:  setupOps[len(setupOps)-1].Ended + 1,
		Ended:    setupOps[len(setupOps)-1].Ended + 2,
		Outcome:  history.OK,
		Request:  &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "CROSS TENANT SELECT * FROM tn0 ORDER BY k"}}},
		Response: &history.Response{},
	})
	c.idem = idempotency.NewTracker(len(c.ops))
	c.probes = probecheck.NewChecker(len(c.ops))
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		t.Fatal(err)
	}
	lastSetupLSN := setupCommits[len(setupCommits)-1].LSN
	c.idem.Index().Group = make([]int, len(c.ops))
	for idx := range c.idem.Index().Group {
		c.idem.Index().Group[idx] = -1
	}
	c.idem.RecordCommit(lastSetupLSN, opt.None[idempotency.CommitClock]())
	c.idem.RecordMarkerCommit(c.ops, lastSetupLSN, 0)
	tn0tv := c.model.Version("tn0", lastSetupLSN)
	if tn0tv == nil || tn0tv.Table == nil {
		t.Fatal("tn0 table missing from setup model")
	}
	tn0 := tn0tv.Table

	var curRows [][]history.Value
	nextLSN := lastSetupLSN + 1
	var midTarget map[string]logentry.LSN
	// Build 11 rounds across the 4 shards; record a snapshot near round 5
	// with a 1-commit skew on shards[1] and shards[2].
	var roundLSNs [11][4]logentry.LSN
	var versions []*txmodel.TableVersion
	for r := range 11 {
		for sIdx, sid := range shards {
			tn := byShard[sid]
			k := int64(r*10 + sIdx + 1)
			row := []history.Value{history.StringValue(tn), history.Int64Value(k), history.StringValue(fmt.Sprintf("w-%d-%d", r, sIdx)), history.BoolValue(true), history.Int64Value(100)}
			curRows = append(slices.Clone(curRows), row)
			c.idem.RecordCommit(nextLSN, opt.None[idempotency.CommitClock]())
			c.shardOf[nextLSN] = ids.ShardID(sid)
			versions = append(versions, &txmodel.TableVersion{LSN: nextLSN, Table: tn0, Rows: slices.Clone(curRows)})
			roundLSNs[r][sIdx] = nextLSN
			nextLSN++
		}
	}
	applyVersionsFixture(t, c.model, map[string][]*txmodel.TableVersion{"tn0": versions})
	midTarget = map[string]logentry.LSN{
		shards[0]: roundLSNs[5][0],
		shards[1]: roundLSNs[6][1], // +1 ahead of pivot
		shards[2]: roundLSNs[4][2], // -1 behind pivot
		shards[3]: roundLSNs[5][3],
	}

	// Build expected rows for midTarget.
	var wantRows [][]history.Value
	for _, sid := range shards {
		sv := c.model.Version("tn0", midTarget[sid])
		for _, row := range sv.Rows {
			if tn, ok := sqlmodel.DefaultTenantLayout().RowTenant(tn0, row); ok && tn != "" && sqlmodel.DefaultTenantLayout().ShardOfTenant(sm, tn) == sid {
				wantRows = append(wantRows, row)
			}
		}
	}

	c.ops[1].Response = &history.Response{Results: []history.StepResult{{Rows: wantRows}}}
	c.findings = checkcore.Findings{}
	if err := c.probes.CheckReads(c.probeEnv()); err != nil {
		t.Fatalf("CheckReads: %v", err)
	}
	if len(c.Violations()) != 0 {
		t.Fatalf("CheckReads reported violations %v on wide skewed multi-shard snapshot, want none", c.Violations())
	}

	// A bogus row that never existed on any shard must still produce a violation.
	bogusRows := append(slices.Clone(wantRows), []history.Value{history.StringValue(byShard[shards[0]]), history.Int64Value(99999), history.StringValue("bogus"), history.BoolValue(false), history.Int64Value(1)})
	c.ops[1].Response = &history.Response{Results: []history.StepResult{{Rows: bogusRows}}}
	c.findings = checkcore.Findings{}
	if err := c.probes.CheckReads(c.probeEnv()); err != nil {
		t.Fatalf("CheckReads bogus: %v", err)
	}
	if len(c.Violations()) == 0 {
		t.Fatal("CheckReads returned no violations for nonexistent row, want TX-4")
	}
}
