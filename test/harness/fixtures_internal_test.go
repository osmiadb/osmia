package harness

import (
	"encoding/json/v2"
	"flag"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// updateCheckFixtures writes the fixtures of the tests of the checks
// (checkFixtures) from new runs of their scripts.
var updateCheckFixtures = flag.Bool("update-check-fixtures", false, "write the fixtures of test/harness/check/testdata/scripts from new runs of their scripts")

// checkFixture is a script of requests whose run on a server gives a
// fixture of the tests of the checks in test/harness/check: its history,
// its commits, and the shards of the commits.
type checkFixture struct {
	name string
	reqs []workload.TxOp
	want []history.Outcome
}

// scriptFixture is the content of a fixture, as the tests of the checks
// read it.
type scriptFixture struct {
	History []history.Event              `json:"history"`
	Commits []history.Commit             `json:"commits"`
	ShardOf map[logentry.LSN]ids.ShardID `json:"shard_of,omitempty"`
}

// sharedLinearizeRequests returns the requests of the script of the
// linearization of SHARED reads across an unrelated change of Meta: the
// setup, G0, G1, M2 on an unrelated table, and D1, which reads sh_cfg.
func sharedLinearizeRequests() []workload.TxOp {
	i, s := history.Int64Value, history.StringValue
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	ddl := func(m int64, steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp("", steps...)
		ex, _ := op.ExecuteTx()
		ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(m), TTLSeconds: 0})
		op.Body = ex
		return op
	}
	latestBatch := func(tn string, steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp(tn, steps...)
		op.MinLatestCatalog = true
		return op
	}
	return []workload.TxOp{
		ddl(1,
			history.Step{SQL: workload.CreateTenantType},
			history.Step{SQL: workload.CreateMarkerTable},
			history.Step{SQL: workload.CreateTenantMarkerTable},
			history.Step{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, PRIMARY KEY (k)) SHARED"},
			history.Step{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			history.Step{SQL: "CREATE TABLE alta (k INT64, w STRING, PRIMARY KEY (k))"},
		),
		latestBatch("",
			step("INSERT INTO sh_cfg (k, v, tag) VALUES ($p1, $p2, $p3)", i(1), i(20), s("init")),
			workload.MarkerStep(2),
		),
		latestBatch("",
			step("UPDATE sh_cfg SET v = v + 1, tag = $p1 WHERE k = $p2", s("t4"), i(1)),
			workload.MarkerStep(3),
		),
		ddl(4, history.Step{SQL: "ALTER TABLE alta ADD COLUMN dk3 Nullable(INT64)"}),
		func() workload.TxOp {
			op := workload.InteractiveTxOp("tenant-1",
				step("SELECT k, v, tag FROM sh_cfg WHERE k = $p1", i(1)),
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(100), i(20)),
				workload.MarkerStepIn("tenant-1", 5),
			)
			op.MinLatestCatalog = true
			return op
		}(),
	}
}

// sharedRenameRequests returns the requests of the script of reads of a
// SHARED table across a rename: the setup, which also runs tables, the
// requests of prelude, G0, the readers, G1, and M2, the statement rename,
// which renames seen_v, or sh_cfg or one of its columns. Each reader is a Transaction of tenant-1 that
// reads sh_cfg (sharedReader). The tests reorder the commits so that the
// readers commit after M2 and G1, in their order, with the names of their
// snapshot and the state of sh_cfg that G0 wrote.
func sharedRenameRequests(rename string, tables []string, prelude []workload.TxOp, readers ...workload.TxOp) []workload.TxOp {
	i, s := history.Int64Value, history.StringValue
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	setup := []history.Step{
		{SQL: workload.CreateTenantType},
		{SQL: workload.CreateMarkerTable},
		{SQL: workload.CreateTenantMarkerTable},
		{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, PRIMARY KEY (k)) SHARED"},
		{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
	}
	for _, sql := range tables {
		setup = append(setup, history.Step{SQL: sql})
	}
	ddl := func(m int64, steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp("", steps...)
		ex, _ := op.ExecuteTx()
		ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(m), TTLSeconds: 0})
		op.Body = ex
		return op
	}
	latestBatch := func(steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp("", steps...)
		op.MinLatestCatalog = true
		return op
	}
	out := append([]workload.TxOp{ddl(1, setup...)}, prelude...)
	out = append(out, sharedLinearizeRequests()[1])
	out = append(out, readers...)
	return append(out,
		latestBatch(
			step("UPDATE sh_cfg SET v = v + 1, tag = $p1 WHERE k = $p2", s("t4"), i(1)),
			workload.MarkerStep(3),
		),
		ddl(4, history.Step{SQL: rename}),
	)
}

// sharedReader returns a Transaction of tenant-1 that runs steps, and then
// inserts the marker m.
func sharedReader(m int64, steps ...history.Step) workload.TxOp {
	op := workload.InteractiveTxOp("tenant-1", append(steps, workload.MarkerStepIn("tenant-1", m))...)
	op.MinLatestCatalog = true
	return op
}

// sharedRenameFixture is a script of sharedRenameRequests, with the name of
// its fixture and the number of its readers.
type sharedRenameFixture struct {
	fixture string
	reqs    []workload.TxOp
	readers int
}

// sharedRenames returns the scripts of sharedRenameRequests: D1 reads
// sh_cfg and writes the row k of tn_sh_out, across a rename of the column
// seen_v that D1 writes, of sh_cfg, or of its column v that D1 reads; D0
// and D1 do so before the same rename on one Data Shard; and D1 reads
// sh_cfg, or reads it through the link c of the row of tn_item that the
// prelude writes, across a rename of sh_cfg that tn_item links to.
func sharedRenames() []sharedRenameFixture {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	read := step("SELECT k, v, tag FROM sh_cfg WHERE k = $p1", i(1))
	write := func(k int64) history.Step {
		return step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(k), i(20))
	}
	d1 := sharedReader(5, read, write(100))
	item := []string{"CREATE TABLE tn_item (g h_tenant, k INT64, cfg Nullable(INT64), PRIMARY KEY (k), LINK c (cfg) TO sh_cfg) TENANT KEY (g)"}
	renameTable := "ALTER TABLE sh_cfg RENAME TO sh_cfg2"
	renameColumn := "ALTER TABLE sh_cfg RENAME COLUMN v TO v2"
	itemOp := workload.ExecuteTxOp("tenant-1",
		step("INSERT INTO tn_item (k, cfg) VALUES ($p1, $p2)", i(1), i(1)),
		workload.MarkerStepIn("tenant-1", 7),
	)
	itemOp.MinLatestCatalog = true
	itemRow := []workload.TxOp{itemOp}
	return []sharedRenameFixture{
		{"shared_rename_column", sharedRenameRequests("ALTER TABLE tn_sh_out RENAME COLUMN seen_v TO seen_w", nil, nil, d1), 1},
		{"shared_rename_shared_column", sharedRenameRequests(renameColumn, nil, nil, d1), 1},
		{"shared_rename_shared_table", sharedRenameRequests(renameTable, nil, nil, d1), 1},
		{"shared_rename_two_shared_column", sharedRenameRequests(renameColumn, nil, nil, sharedReader(5, read, write(100)), sharedReader(6, read, write(101))), 2},
		{"shared_rename_two_shared_table", sharedRenameRequests(renameTable, nil, nil, sharedReader(5, read, write(100)), sharedReader(6, read, write(101))), 2},
		{"shared_rename_linked_table", sharedRenameRequests(renameTable, item, itemRow, d1), 1},
		{"shared_rename_linked_path", sharedRenameRequests(renameTable, item, itemRow, sharedReader(5,
			step("SELECT i.k, i.c.v, i.c.tag FROM tn_item AS i WHERE i.k = $p1", i(1)),
			write(100),
		)), 1},
	}
}

// fenceRequests returns the requests of the script of the fences of one
// tenant: the setup, a write, a FENCE TENANT with SET AUTO_INCREMENT and an
// insert, a batch and a Query without the fence_token, which fail with
// TENANT_FENCED, a batch and a Query with it, UNFENCE TENANT FORCE without
// it, a Query with it, which fails with TENANT_FENCED, a batch without it,
// and a read of system.auto_increments of the tenant.
func fenceRequests() []workload.TxOp {
	i, s := history.Int64Value, history.StringValue
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	tok, err := newFenceToken(rand.New(rand.NewPCG(1, 2)))
	if err != nil {
		panic(err)
	}
	tn := fenceTenant
	insert := step("INSERT INTO "+workload.ApTable+" (n, w) VALUES ($p1, $p2)", i(workload.StartAmount), s("w"))
	read := step("SELECT id, n FROM " + workload.ApTable + " ORDER BY id")
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateTenantType},
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: workload.CreateTenantMarkerTable},
		history.Step{SQL: "CREATE TABLE " + workload.ApTable + " (g h_tenant, id INT64 AUTO_INCREMENT, n INT64, w STRING, PRIMARY KEY (id)) TENANT KEY (g)"},
	)
	exDDL, _ := ddlOp.ExecuteTx()
	exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = exDDL
	withTok := func(op workload.TxOp) workload.TxOp { op.FenceToken = tok; return op }
	seed := workload.ExecuteTxOp(tn, insert, workload.MarkerStepIn(tn, 2))
	seed.MinLatestCatalog = true
	return []workload.TxOp{
		ddlOp,
		seed,
		withTok(workload.ExecuteTxOp(tn, history.Step{SQL: "FENCE TENANT"}, step("SET AUTO_INCREMENT ON "+workload.ApTable+" (id) = $p1", i(100)), insert, workload.MarkerStepIn(tn, 3))),
		workload.ExecuteTxOp(tn, insert, workload.MarkerStepIn(tn, 4)),
		workload.QueryStepOp(tn, read),
		withTok(workload.ExecuteTxOp(tn, insert, workload.MarkerStepIn(tn, 5))),
		withTok(workload.QueryStepOp(tn, read)),
		workload.ExecuteTxOp(tn, history.Step{SQL: "UNFENCE TENANT FORCE"}),
		withTok(workload.QueryStepOp(tn, read)),
		workload.ExecuteTxOp(tn, insert, workload.MarkerStepIn(tn, 6)),
		workload.QueryStepOp(tn, step(workload.AutoIncrementsSQL)),
	}
}

// checkFixtures returns the scripts of the fixtures of the tests of the
// checks.
func checkFixtures() []checkFixture {
	i, s := history.Int64Value, history.StringValue
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	_ = s
	reqs := sharedLinearizeRequests()
	five := []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK}
	ddl := func(m int64, steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp("", steps...)
		ex, _ := op.ExecuteTx()
		ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(m), TTLSeconds: 0})
		op.Body = ex
		return op
	}
	latestBatch := func(tn string, steps ...history.Step) workload.TxOp {
		op := workload.ExecuteTxOp(tn, steps...)
		op.MinLatestCatalog = true
		return op
	}
	fixtures := []checkFixture{
		{name: "shared_linearize_meta_ddl", reqs: reqs, want: five},
		{name: "shared_linearize_insert_select", reqs: []workload.TxOp{
			reqs[0],
			reqs[1],
			latestBatch("tenant-1",
				step("INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg WHERE k = $p2", i(100), i(1)),
				workload.MarkerStepIn("tenant-1", 5),
			),
			reqs[2],
			reqs[3],
		}, want: five},
		{name: "shared_linearize_touch", reqs: []workload.TxOp{
			reqs[0],
			reqs[1],
			reqs[2],
			ddl(4, history.Step{SQL: "ALTER TABLE sh_cfg ADD COLUMN extra Nullable(INT64)"}),
			reqs[4],
		}, want: five},
		{name: "shared_linearize_nominal_type", reqs: []workload.TxOp{
			ddl(1,
				history.Step{SQL: workload.CreateTenantType},
				history.Step{SQL: workload.CreateMarkerTable},
				history.Step{SQL: workload.CreateTenantMarkerTable},
				history.Step{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, PRIMARY KEY (k)) SHARED"},
				history.Step{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			),
			latestBatch("",
				step("INSERT INTO sh_cfg (k, v, tag) VALUES ($p1, $p2, $p3)", i(1), i(20), s("init")),
				workload.MarkerStep(2),
			),
			latestBatch("",
				step("UPDATE sh_cfg SET v = v + 1, tag = $p1 WHERE k = $p2", s("t4"), i(1)),
				workload.MarkerStep(3),
			),
			ddl(4, history.Step{SQL: "CREATE TYPE nom_v AS INT64"}),
			ddl(5, history.Step{SQL: "DROP TYPE nom_v"}),
		}, want: five},
		{name: "fence_tenant", reqs: fenceRequests(), want: []history.Outcome{
			history.OK, history.OK, history.OK, history.Fail, history.Fail, history.OK, history.OK, history.OK, history.Fail, history.OK, history.OK,
		}},
		{name: "cross_tenant_setup", reqs: []workload.TxOp{
			ddl(1, history.Step{SQL: workload.CreateTenantType}, history.Step{SQL: workload.CreateMarkerTable}, history.Step{SQL: workload.CreateTenantMarkerTable}, history.Step{SQL: workload.CreateData("tn0", false)}),
		}, want: []history.Outcome{history.OK}},
	}
	for _, r := range sharedRenames() {
		fixtures = append(fixtures, checkFixture{name: r.fixture, reqs: r.reqs, want: slices.Repeat([]history.Outcome{history.OK}, len(r.reqs))})
	}
	return fixtures
}

// TestCheckScriptFixtures runs the script of each fixture of the tests of
// the checks on a server. With -update-check-fixtures, it writes the
// fixture; otherwise it checks that the fixture holds the requests of the
// script, with their outcomes.
func TestCheckScriptFixtures(t *testing.T) {
	NeedProcesses(t)
	for _, f := range checkFixtures() {
		t.Run(f.name, func(t *testing.T) {
			path := filepath.Join("check", "testdata", "scripts", f.name+".json")
			if !*updateCheckFixtures {
				b, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var got scriptFixture
				if err := json.Unmarshal(b, &got); err != nil {
					t.Fatal(err)
				}
				ops, err := history.Ops(got.History)
				if err != nil {
					t.Fatal(err)
				}
				if len(ops) != len(f.reqs) {
					t.Fatalf("the fixture has %d operations, and the script %d requests", len(ops), len(f.reqs))
				}
				for k, op := range ops {
					if !slices.EqualFunc(op.Request.Steps(), f.reqs[k].Steps(), func(a, b history.Step) bool {
						return a.SQL == b.SQL && history.RowText(a.Params) == history.RowText(b.Params)
					}) || op.Outcome != f.want[k] {
						t.Fatalf("operation %d of the fixture is not request %d of the script: run the test with -update-check-fixtures", k, k)
					}
				}
				return
			}
			events, commits, shardOf := runFixtureScript(t, f.reqs, f.want)
			b, err := json.Marshal(scriptFixture{History: events, Commits: commits, ShardOf: shardOf})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, b, 0o644); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// runFixtureScript runs the requests reqs on a server, and returns the
// history, the commits, and the shards of the commits.
func runFixtureScript(t *testing.T, reqs []workload.TxOp, want []history.Outcome) ([]history.Event, []history.Commit, map[logentry.LSN]ids.ShardID) {
	t.Helper()
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("the server of the script stopped by itself: %v", vs)
	}
	events := rec.history()
	ops, err := history.Ops(events)
	if err != nil {
		t.Fatal(err)
	}
	for k, op := range ops {
		if op.Outcome != want[k] {
			t.Fatalf("operation %d of the script ended with %s (%s), want %s", k, op.Outcome, op.Error, want[k])
		}
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	commits, shardOf, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	return events, commits, shardOf
}

// TestSharedLinearizeSchedulesPassTheSerialRun checks that the serial run of
// the schedules of the script of sharedLinearizeRequests that the checks
// take (the tests of check on the fixtures of the script) gives the results
// of the run: D1 reads the state of G0 while G1 and the unrelated change M2
// overlap it, and, with D1 as an INSERT ... SELECT, M2 finished before D1
// while G1 overlapped both. Of the scripts of sharedRenameRequests, the
// readers read the state of G0, and commit after G1 and after M2, which
// renames the column that they write, or sh_cfg or its column that they
// read, directly or through a link.
func TestSharedLinearizeSchedulesPassTheSerialRun(t *testing.T) {
	i, s := history.Int64Value, history.StringValue
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	five := []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK}
	t.Run("concurrent_unrelated_meta_ddl", func(t *testing.T) {
		ops, commits, shardOf, layers, _, _ := runMultiScript(t, sharedLinearizeRequests(), five)
		mut := slices.Clone(ops)
		mut[0].Invoked, mut[0].Ended = 0, 2
		mut[1].Invoked, mut[1].Ended = 4, 6
		mut[2].Invoked, mut[2].Ended = 10, 40
		mut[3].Invoked, mut[3].Ended = 20, 30
		d1 := mut[4]
		d1.Invoked, d1.Ended = 15, 35
		res := slices.Clone(d1.Response.Results)
		res[0] = history.StepResult{MatchedCount: res[0].MatchedCount, ChangedCount: res[0].ChangedCount, Columns: res[0].Columns, Rows: [][]history.Value{{i(1), i(20), s("init")}}}
		d1.Response = &history.Response{Results: res}
		mut[4] = d1
		c, err := check.TransactionsOnShards(mut, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if vs := c.Violations(); len(vs) > 0 {
			t.Fatalf("valid cross-unrelated-Meta-DDL SHARED race falsely rejected: %v", vs)
		}
		serialVs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, layers, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("checkSerial: %v", err)
		}
		if len(serialVs) > 0 {
			t.Fatalf("checkSerial violations: %v", serialVs)
		}
	})
	t.Run("unrelated_meta_ddl_finished_before_tx_while_shard0_concurrent", func(t *testing.T) {
		reqs := sharedLinearizeRequests()
		isIns := workload.ExecuteTxOp("tenant-1",
			step("INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg WHERE k = $p2", i(100), i(1)),
			workload.MarkerStepIn("tenant-1", 5),
		)
		isIns.MinLatestCatalog = true
		isReqs := []workload.TxOp{
			reqs[0],
			reqs[1],
			isIns,
			reqs[2],
			reqs[3],
		}
		isOps, isCommits, isShardOf, isLayers, _, _ := runMultiScript(t, isReqs, five)
		c0, err := check.TransactionsOnShards(isOps, isCommits, isShardOf)
		if err != nil {
			t.Fatal(err)
		}
		d1, g1, m2 := c0.Committed(2)[0], c0.Committed(3)[0], c0.Committed(4)[0]
		byLSN := make(map[logentry.LSN]history.Commit, len(isCommits))
		var order []logentry.LSN
		for _, cm := range isCommits {
			byLSN[cm.LSN] = cm
			if cm.LSN != d1 && cm.LSN != g1 && cm.LSN != m2 {
				order = append(order, cm.LSN)
			}
		}
		order = append(order, g1, m2, d1)
		commits := make([]history.Commit, len(order))
		shardOf := make(map[logentry.LSN]ids.ShardID, len(order))
		for k, lsn := range order {
			commits[k] = history.Commit{LSN: logentry.LSN(k + 1), Data: byLSN[lsn].Data}
			shardOf[logentry.LSN(k+1)] = isShardOf[lsn]
		}
		mut := slices.Clone(isOps)
		mut[0].Invoked, mut[0].Ended = 0, 2
		mut[1].Invoked, mut[1].Ended = 4, 6
		mut[2].Invoked, mut[2].Ended = 15, 35
		mut[3].Invoked, mut[3].Ended = 10, 40
		mut[4].Invoked, mut[4].Ended = 11, 14
		c, err := check.TransactionsOnShards(mut, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if vs := c.Violations(); len(vs) > 0 {
			t.Fatalf("valid M2 -> D1 -> G1 schedule falsely rejected: %v", vs)
		}
		serialVs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, isLayers, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout())
		if err != nil {
			t.Fatalf("checkSerial: %v", err)
		}
		if len(serialVs) > 0 {
			t.Fatalf("checkSerial violations on M2 -> D1 -> G1: %v", serialVs)
		}
	})
	for _, r := range sharedRenames() {
		t.Run("across_"+r.fixture+"_at_an_earlier_shard0_state", func(t *testing.T) {
			ops, commits, shardOf, layers, _, _ := runMultiScript(t, r.reqs, slices.Repeat([]history.Outcome{history.OK}, len(r.reqs)))
			c0, err := check.TransactionsOnShards(ops, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			readers := r.readers
			first := len(ops) - 2 - readers
			var moved []history.Commit
			for k := range readers {
				d := slices.IndexFunc(commits, func(cm history.Commit) bool { return cm.LSN == c0.Committed(first + k)[0] })
				moved = append(moved, commits[d])
			}
			order := slices.DeleteFunc(slices.Clone(commits), func(cm history.Commit) bool {
				return slices.ContainsFunc(moved, func(m history.Commit) bool { return m.LSN == cm.LSN })
			})
			order = append(order, moved...)
			re := make([]history.Commit, len(order))
			reShard := make(map[logentry.LSN]ids.ShardID, len(order))
			for k, cm := range order {
				re[k] = history.Commit{LSN: logentry.LSN(k + 1), Data: cm.Data}
				reShard[logentry.LSN(k+1)] = shardOf[cm.LSN]
			}
			mut := slices.Clone(ops)
			for k := range first - 1 {
				mut[k].Invoked, mut[k].Ended = k, k+1
			}
			mut[first-1].Invoked, mut[first-1].Ended = 4, 6
			for k := range readers {
				mut[first+k].Invoked, mut[first+k].Ended = 15+k, 35+k
			}
			mut[first+readers].Invoked, mut[first+readers].Ended = 10, 40
			mut[first+readers+1].Invoked, mut[first+readers+1].Ended = 20, 30
			c, err := check.TransactionsOnShards(mut, re, reShard)
			if err != nil {
				t.Fatal(err)
			}
			if vs := c.Violations(); len(vs) > 0 {
				t.Fatalf("the readers across the rename at the state of G0 falsely rejected: %v", vs)
			}
			serialVs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, layers, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout())
			if err != nil {
				t.Fatalf("checkSerial: %v", err)
			}
			if len(serialVs) > 0 {
				t.Fatalf("checkSerial violations on the readers across the rename: %v", serialVs)
			}
		})
	}
}
