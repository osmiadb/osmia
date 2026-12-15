//go:build osmiatest

package harness

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/node"
)

// The tests of the columnar projection run scripts on a server. The setup of
// each load creates clGlob and the tables of the analytic queries, and
// inserts fewer rows into each table than a shard seals. A script then
// inserts clRows rows into clGlob, which the shard seals into one .cpart file
// of its own, and waits until the server holds the file. The last life reads every table, and
// the check of the projection runs on the state of its stop.

// clScript returns the script that inserts clRows rows into clGlob, waits
// for their seal, and then sends the requests of then, which gets the first
// ID of the rows.
func clScript(then func(p *planner, rng *rand.Rand, lo int64) []txOp) func(l txLoad, p *planner) []txOp {
	return func(_ txLoad, p *planner) []txOp {
		rng := rand.New(rand.NewPCG(14, 14))
		lo := clBulkIDs + (p.markers+1)*clBulkSpan
		settle := clSettle(lo)
		settle.awaitParts = 1
		ops := []txOp{
			{method: history.MethodExecuteTx, steps: p.marked([]history.Step{p.clRows(rng, lo)})},
			settle,
		}
		if then != nil {
			ops = append(ops, then(p, rng, lo)...)
		}
		return ops
	}
}

// clSettle returns a Query of clGlob after the time that the steps of the
// projection take to seal its rows, which have the IDs from lo on.
func clSettle(lo int64) txOp {
	return txOp{method: history.MethodQuery, wait: clStepWait, steps: []history.Step{{SQL: "SELECT count(*) AS c FROM " + clGlob + " AS e WHERE e.id >= $p1", Params: []history.Value{history.Int64Value(lo)}}}}
}

// clMarkQuarter returns a batch that changes a quarter of the rows of
// clGlob, from the ID lo on, and a Query after the time of a rewrite.
func clMarkQuarter(p *planner, _ *rand.Rand, lo int64) []txOp {
	return []txOp{
		{method: history.MethodExecuteTx, steps: p.marked([]history.Step{{
			SQL: "UPDATE " + clGlob + " SET n = n + 1, w = $p1 WHERE id >= $p2 AND id < $p3", Params: []history.Value{p.writer(), history.Int64Value(lo), history.Int64Value(lo + clRows/4)},
		}})},
		clSettle(lo),
	}
}

// TestColumnarRunReportsASealThatDropsARow runs the seal of the rows of
// clGlob with a defect of the steps of the projection: the seal leaves the
// first row of each tenant out of its file, and raises the watermark over
// it. A reader of the projection then does not read the row, and the check
// of the projection reports CL-1.
func TestColumnarRunReportsASealThatDropsARow(t *testing.T) {
	checkDefect(t, "cpart_seal_drops_a_row", ofViolation("CL-1", "no .cpart file holds it"), serverScript(clScript(nil)))
}

// TestColumnarRunReportsAWriteOfASealedRowWithNoMark changes a quarter of the
// sealed rows of clGlob with a defect of the State Machine: the writes set
// no mark. A reader of the projection then reads the old values from the
// file, and the check of the projection reports CL-1.
func TestColumnarRunReportsAWriteOfASealedRowWithNoMark(t *testing.T) {
	checkDefect(t, "cpart_skip_mark_on_write", ofViolation("CL-1", "and the KV Store holds"), serverScript(clScript(clMarkQuarter)))
}

// TestColumnarRunReportsBytesOfASealThatDependOnTheNode runs the seal of the
// rows of clGlob with a defect of the steps of the projection: the seal
// writes the count of the seals of the process as the size of each row. A
// new encode of the rows from the KV Store gives another file, and the check
// of the projection reports CL-3.
func TestColumnarRunReportsBytesOfASealThatDependOnTheNode(t *testing.T) {
	checkDefect(t, "cpart_non_deterministic_bytes", ofInvariant("CL-3"), serverScript(clScript(nil)))
}

// TestColumnarRunReportsAViewThatDoesNotHoldItsFiles runs the Transaction of
// clOpenView with a defect of the State Machine: a View does not hold the
// .cpart files of its state. The rewrite of the file of clGlob removes the
// file after the checkpoint that makes the rewrite durable, and the last
// read of the Transaction, through its snapshot, reads the removed file. The
// server stops by itself, which the stop check reports.
func TestColumnarRunReportsAViewThatDoesNotHoldItsFiles(t *testing.T) {
	stop := violationKind{name: "a stop of the server by itself", is: func(v history.Violation) bool { return v.Check == history.CheckNameStop }}
	checkDefect(t, "cpart_unlinked_while_pinned", stop, serverScript(clScript(func(p *planner, rng *rand.Rand, lo int64) []txOp {
		return []txOp{p.clOpenView(rng, lo)}
	})))
}

// clFlipRun is the run of a changed bit of the .cpart file of clGlob: the
// life with the script of clScript, a life whose server starts with the
// changed bit, marks a quarter of the rows of clGlob, which makes the shard
// rewrite the file, and reads every table, and a life with the bit changed
// back. The file of clGlob is the one .cpart file of the server.
func clFlipRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	lives := []serverLife{
		{load: true, small: true},
		{small: true, cpartFlip: &Flip{Seed: uint64(s)}, restore: true},
		{small: true},
	}
	return runServerFault(ctx, root, serverRun{seed: s, lives: lives, defects: defects, script: clScript(nil)})
}

// TestColumnarChangedBitOfAFileStopsTheServer changes a bit of a chunk of the
// .cpart file of clGlob, and makes the shard rewrite the file. The rewrite
// reads the changed chunk, and the server stops with data_corrupted, which
// names the file. The run reports no violation.
func TestColumnarChangedBitOfAFileStopsTheServer(t *testing.T) {
	NeedProcesses(t)
	res, _, err := clFlipRun(Context(t), t.TempDir(), FixedSeeds()[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	reportRunViolations(t, res)
	if res.Scenes[SceneCpartByteChanged] != 1 {
		t.Fatalf("the run changed %d bits of .cpart files, want 1", res.Scenes[SceneCpartByteChanged])
	}
	if !res.Stop.Stopped || res.Stop.Want != events.DataCorrupted("").Event() {
		t.Fatalf("the server ended the life with the changed bit with %+v, want a stop with data_corrupted", res.Stop)
	}
}

// TestColumnarRunReportsARewriteThatSkipsChecksums runs the run of
// clFlipRun with a defect of the steps of the projection: a rewrite that
// reads a chunk whose checksum does not match retires the file, and does
// not stop the server. The rows of the file that no mark names are then in
// no file, and the check of the projection reports CL-1.
func TestColumnarRunReportsARewriteThatSkipsChecksums(t *testing.T) {
	checkDefect(t, "cpart_read_skips_checksums", ofViolation("CL-1", "no .cpart file holds it"), clFlipRun)
}

// TestColumnarScriptReachesEachScene runs a script of the projection on
// a server: a bulk insert into the events of the one tenant of h_dev, which
// the shard seals into a file of that tenant alone, the Transaction of
// clOpenView, across the rewrite of the file of clGlob, and a TRUNCATE
// TABLE of the events of the tenant, which retires its file. Each scene of
// ColumnarSceneNames happens, and the run reports no violation.
func TestColumnarScriptReachesEachScene(t *testing.T) {
	NeedProcesses(t)
	script := clScript(func(p *planner, rng *rand.Rand, lo int64) []txOp {
		dev := clDevTenant()
		_, _, bulk := p.clBulk(rng, dev, anEv("h_dev"), clRows)
		return []txOp{
			bulk,
			p.clOpenView(rng, lo),
			{method: history.MethodExecuteTx, tenant: dev, wait: clStepWait, steps: p.markedIn(dev, []history.Step{{SQL: "TRUNCATE TABLE " + anEv("h_dev")}})},
			clSettle(lo),
		}
	})
	lives := []serverLife{{load: true, small: true}, {small: true}}
	res, _, err := runServerFault(Context(t), t.TempDir(), serverRun{seed: FixedSeeds()[0], lives: lives, script: script})
	if err != nil {
		t.Fatal(err)
	}
	reportRunViolations(t, res)
	if missing := res.Scenes.Missing(check.ColumnarSceneNames); len(missing) > 0 {
		t.Errorf("the scenes %v of the projection did not happen, scenes %v", missing, res.Scenes)
	}
}

// reportRunViolations fails the test on each violation of the run res.
func reportRunViolations(t *testing.T, res *Result) {
	t.Helper()
	for _, v := range res.Violations {
		t.Error(v)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("the run found %d violations, kept in %s", len(res.Violations), res.Kept)
	}
}

// clRowGroupMax is the most rows of an insert of clRowGroupBulk.
const clRowGroupMax = 4500

// clRowGroupBulk returns a batch of two bulk inserts into an_g of more than
// half of a Row Group each, so that the shard seals them into a file of two
// Row Groups, and a Query of the aggregates of an_g after the shard holds
// parts .cpart files.
func (p *planner) clRowGroupBulk(rng *rand.Rand, parts int) []txOp {
	half := func() int { return colpart.RowGroupRows/2 + 1 + rng.IntN(clRowGroupMax-colpart.RowGroupRows/2) }
	_, _, op := p.clBulk(rng, "", anGlob, half(), half())
	return []txOp{op, {method: history.MethodQuery, awaitParts: parts, steps: []history.Step{{SQL: "SELECT count(*) AS c, sum(e.n) AS s, min(e.at) AS lo, approx_count_distinct(e.s) AS d, approx_percentile(e.f, 0.5) AS q FROM " + anGlob + " AS e"}}}}
}

// clServerRun runs the setup of the load of the first fixed seed and the
// requests of script on a server, in one life that SIGTERM ends, and
// returns the data directory of the server, the committed entries that the
// harness read back from its WAL, and the history.
func clServerRun(t *testing.T, script func(l txLoad, p *planner) []txOp) (string, *multiReadBack, []history.Op) {
	t.Helper()
	NeedProcesses(t)
	l, p := newTxLoadWithPlanner(FixedSeeds()[0])
	ops := slices.Concat(l.setup, script(l, p))
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, 0, 0, ops, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop); len(vs) > 0 {
		t.Fatalf("the server stopped by itself: %v", vs)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	return dataDir, mr, h
}

// TestColumnarRowGroupsOfABulkInsertKeepTheInvariants runs the bulk insert
// of clRowGroupBulk on a server: more rows of an_g than a Row Group in one
// batch, which the shard seals into one file of two Row Groups, and reads
// of the aggregates of the rows through the file. The history passes the
// checks of the transactions, the state of the stop with its files passes
// the checks of the projection (CL-1, CL-3, CL-4), and the replay of the
// committed entries of each shard from the empty state, with no file, has
// the digest of that state (CL-2).
func TestColumnarRowGroupsOfABulkInsertKeepTheInvariants(t *testing.T) {
	dataDir, mr, ops := clServerRun(t, clScript(func(p *planner, rng *rand.Rand, lo int64) []txOp {
		return append(p.clRowGroupBulk(rng, 2), clSettle(lo))
	}))
	commits, _, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	if vs, err := check.CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Fatalf("CheckTransactions reported %v, %v, want none", vs, err)
	}
	states, _, vs, err := openStopAllChecked(dataDir, mr.byShard, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("the check of the projection reported %v, want none", vs)
	}
	for _, sid := range node.AllShardIDs() {
		if vs := check.CheckReplay(states[sid], []check.Replay{{Path: check.PathEmpty, State: mr.byShard[sid].state}}); len(vs) > 0 {
			t.Errorf("shard %q: CheckReplay reported %v, want none", sid, vs)
		}
	}
	m, err := check.OpenMachine(vfs.OS{}, node.ShardDir(dataDir, shardmap.GlobalID), nil)
	if err != nil {
		t.Fatal(err)
	}
	groups := 0
	for _, part := range m.ColumnarParts() {
		groups = max(groups, int(part.Meta.GetRowGroupCount()))
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if groups < 2 {
		t.Fatalf("the files of the Global Shard have at most %d Row Groups, want a file of 2", groups)
	}
}

// TestColumnarCheckReportsTheFilesOfTheDirectory runs the script of
// clScript on a server, and checks the state of its stop with each of
// these files added to the directory of the Columnar Store of the Global
// Shard: a .cpart file whose name is not the digest of its bytes (CL-3), a
// .cpart file that the state does not name (CL-4), and a temporary file
// (CL-4). The state as the server left it has no violation.
func TestColumnarCheckReportsTheFilesOfTheDirectory(t *testing.T) {
	dataDir, mr, _ := clServerRun(t, clScript(nil))
	other := []byte("bytes of no .cpart file of the state")
	sum := sha256.Sum256(other)
	for _, tc := range []struct {
		name, file string
		data       []byte
		inv, word  string
	}{
		{"none", "", nil, "", ""},
		{"a misnamed file", strings.Repeat("ab", sha256.Size) + check.CpartSuffix, other, "CL-3", "SHA-256 digest"},
		{"an unnamed file", hex.EncodeToString(sum[:]) + check.CpartSuffix, other, "CL-4", "which the state does not name"},
		{"a temporary file", "7" + check.CpartTmpSuffix, other, "CL-4", "temporary file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			if err := os.CopyFS(data, os.DirFS(dataDir)); err != nil {
				t.Fatal(err)
			}
			if tc.file != "" {
				if err := os.WriteFile(filepath.Join(node.ShardDir(data, shardmap.GlobalID), check.ColumnarStoreDir, tc.file), tc.data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			_, _, vs, err := openStopAllChecked(data, mr.byShard, true)
			if err != nil {
				t.Fatal(err)
			}
			if tc.inv == "" {
				if len(vs) > 0 {
					t.Fatalf("the check of the projection reported %v on the state of the stop, want none", vs)
				}
				return
			}
			if len(vs) != 1 || vs[0].Invariant != tc.inv || !strings.Contains(vs[0].Message, tc.word) {
				t.Fatalf("the check of the projection reported %v, want one violation of %s that says %q", vs, tc.inv, tc.word)
			}
		})
	}
}
