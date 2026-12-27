//go:build osmiatest

package harness

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// The tests of the columnar projection run scripts on a server. The setup of
// each load creates clGlob and the tables of the analytic queries, and
// inserts fewer rows into each table than a shard seals. A script then
// inserts workload.CLRows rows into clGlob, which the shard seals into one .cpart file
// of its own, and waits until the server holds the file. The last life reads every table, and
// the check of the projection runs on the state of its stop.

// clScript returns the script that inserts workload.CLRows rows into clGlob, waits
// for their seal, and then sends the requests of then, which gets the first
// ID of the rows.
func clScript(then func(p *workload.Planner, rng *rand.Rand, lo int64) []workload.TxOp) func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
	return func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		rng := rand.New(rand.NewPCG(14, 14))
		lo := workload.CLBulkIDs + (p.Markers+1)*workload.CLBulkSpan
		settle := clSettle(lo)
		settle.AwaitParts = 1
		ops := []workload.TxOp{
			workload.ExecuteTxOp("", p.Marked([]history.Step{p.CLRows(rng, lo)})...),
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
func clSettle(lo int64) workload.TxOp {
	op := workload.QueryStepOp("", history.Step{SQL: "SELECT count(*) AS c FROM " + workload.CLGlob + " AS e WHERE e.id >= $p1", Params: []history.Value{history.Int64Value(lo)}})
	op.Wait = workload.CLStepWait
	return op
}

// clMarkQuarter returns a batch that changes a quarter of the rows of
// clGlob, from the ID lo on, and a Query after the time of a rewrite.
func clMarkQuarter(p *workload.Planner, _ *rand.Rand, lo int64) []workload.TxOp {
	return []workload.TxOp{
		workload.ExecuteTxOp("", p.Marked([]history.Step{{
			SQL: "UPDATE " + workload.CLGlob + " SET n = n + 1, w = $p1 WHERE id >= $p2 AND id < $p3", Params: []history.Value{p.Writer(), history.Int64Value(lo), history.Int64Value(lo + workload.CLRows/4)},
		}})...),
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

// TestColumnarStateCheckReportsADefectOfTheProjection runs the defects of
// TestColumnarRunReportsASealThatDropsARow and
// TestColumnarRunReportsAWriteOfASealedRowWithNoMark, and names the
// violation that the check of the state of the node (shardState) reports:
// the projected tuples of the file of clGlob differ from those of its rows.
func TestColumnarStateCheckReportsADefectOfTheProjection(t *testing.T) {
	for _, tc := range []struct {
		name, defect string
		then         func(p *workload.Planner, rng *rand.Rand, lo int64) []workload.TxOp
	}{
		{"a seal that drops a row", "cpart_seal_drops_a_row", nil},
		{"a write of a sealed row with no mark", "cpart_skip_mark_on_write", clMarkQuarter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkDefect(t, tc.defect, ofViolation("CL-1", "projected tuples"), serverScript(clScript(tc.then)))
		})
	}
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
	checkDefect(t, "cpart_unlinked_while_pinned", stop, serverScript(clScript(func(p *workload.Planner, rng *rand.Rand, lo int64) []workload.TxOp {
		return []workload.TxOp{p.CLOpenView(rng, lo)}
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
	if !res.Stop.Stopped || res.Stop.Want != events.DataCorrupted(dberr.Msg{}).Event() {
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
	script := clScript(func(p *workload.Planner, rng *rand.Rand, lo int64) []workload.TxOp {
		dev := workload.CLDevTenant()
		_, _, bulk := p.CLBulk(rng, dev, workload.AnEv("h_dev"), workload.CLRows)
		trunc := workload.ExecuteTxOp(dev, p.MarkedIn(dev, []history.Step{{SQL: "TRUNCATE TABLE " + workload.AnEv("h_dev")}})...)
		trunc.Wait = workload.CLStepWait
		return []workload.TxOp{
			bulk,
			p.CLOpenView(rng, lo),
			trunc,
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
func clRowGroupBulk(p *workload.Planner, rng *rand.Rand, parts int) []workload.TxOp {
	half := func() int { return colpart.RowGroupRows/2 + 1 + rng.IntN(clRowGroupMax-colpart.RowGroupRows/2) }
	_, _, op := p.CLBulk(rng, "", workload.AnGlob, half(), half())
	q := workload.QueryStepOp("", history.Step{SQL: "SELECT count(*) AS c, sum(e.n) AS s, min(e.at) AS lo, approx_count_distinct(e.s) AS d, approx_percentile(e.f, 0.5) AS q FROM " + workload.AnGlob + " AS e"})
	q.AwaitParts = parts
	return []workload.TxOp{op, q}
}

// clServerRun runs the setup of the load of the first fixed seed and the
// requests of script on a server, in one life that SIGTERM ends, and
// returns the data directory of the server, the committed entries that the
// harness read back from its WAL, and the history.
func clServerRun(t *testing.T, script func(l workload.TxLoad, p *workload.Planner) []workload.TxOp) (string, *multiReadBack, []history.Op) {
	t.Helper()
	NeedProcesses(t)
	l, p := workload.NewTxLoadWithPlanner(uint64(FixedSeeds()[0]), sqlmodel.DefaultTenantLayout())
	ops := slices.Concat(l.Setup, script(l, p))
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, ops, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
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
	dataDir, mr, ops := clServerRun(t, clScript(func(p *workload.Planner, rng *rand.Rand, lo int64) []workload.TxOp {
		return append(clRowGroupBulk(p, rng, 2), clSettle(lo))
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

// TestColumnarStateCheckReportsAChangedFileAndAStaleRow runs the script of
// clScript on a server, and reads the state of its stop with openStopAll,
// which checks the projection of each shard with node.VerifyView: as the
// server left it, with a changed byte in the middle of the .cpart file of
// clGlob, and with the values of the rows of clGlob moved each to the row
// after it in the KV Store, with no mark, so that the file holds rows that
// the KV Store no longer holds. The state as the server left it has no
// violation and a file whose rows the check reads; the changed byte fails
// the scrub of the file (CL-3), and the moved values make the projected
// tuples of the file differ from those of the rows (CL-1).
func TestColumnarStateCheckReportsAChangedFileAndAStaleRow(t *testing.T) {
	dataDir, mr, _ := clServerRun(t, clScript(nil))
	for _, tc := range []struct {
		name      string
		change    func(t *testing.T, shardDir string)
		inv, word string
	}{
		{"none", nil, "", ""},
		{"a changed byte", clChangeFileByte, "CL-3", "found corrupted data"},
		{"stale rows", clMoveRowValues, "CL-1", "projected tuples"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			if err := os.CopyFS(data, os.DirFS(dataDir)); err != nil {
				t.Fatal(err)
			}
			shardDir := node.ShardDir(data, shardmap.GlobalID)
			if tc.change != nil {
				tc.change(t, shardDir)
			}
			_, _, vs, err := openStopAllChecked(data, mr.byShard, false)
			if err != nil {
				t.Fatal(err)
			}
			_, _, cvs, err := openStopAllChecked(data, mr.byShard, true)
			if err != nil {
				t.Fatalf("the check of the state with the columnar check returned %v, want the violations", err)
			}
			if tc.inv != "" {
				if len(vs) != 1 || vs[0].Invariant != tc.inv || !strings.Contains(vs[0].Message, tc.word) {
					t.Fatalf("the check of the state reported %v, want one violation of %s that says %q", vs, tc.inv, tc.word)
				}
				if !slices.ContainsFunc(cvs, func(v history.Violation) bool {
					return v.Invariant == tc.inv && strings.Contains(v.Message, tc.word)
				}) {
					t.Fatalf("the check of the state with the columnar check reported %v, want a violation of %s that says %q", cvs, tc.inv, tc.word)
				}
				if _, _, err := openStopAll(data, mr.byShard); err == nil {
					t.Fatal("openStopAll returned no error, want the violation of the check of the projection")
				}
				return
			}
			if len(vs) > 0 || len(cvs) > 0 {
				t.Fatalf("the check of the state reported %v, and with the columnar check %v, on the state of the stop, want none", vs, cvs)
			}
			m, err := check.OpenMachine(vfs.OS{}, shardDir, nil)
			if err != nil {
				t.Fatal(err)
			}
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(errors.Join(err, m.Close()))
			}
			c, err := node.VerifyView(v)
			if err = errors.Join(err, v.Close(), m.Close()); err != nil {
				t.Fatal(err)
			}
			if p := c.Projection; p.Files == 0 || p.CpartRows < workload.CLRows || p.KVRows != p.CpartRows {
				t.Fatalf("the check of the Global Shard read %d files with %d rows, and %d rows of the KV Store, want a file with at least %d rows", p.Files, p.CpartRows, p.KVRows, workload.CLRows)
			}
		})
	}
}

// clChangeFileByte changes the byte in the middle of the one .cpart file of
// the shard in shardDir.
func clChangeFileByte(t *testing.T, shardDir string) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(shardDir, check.ColumnarStoreDir, "*"+check.CpartSuffix))
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 1 {
		t.Fatalf("the shard holds the .cpart files %v, want one", names)
	}
	b, err := os.ReadFile(names[0])
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 0x10
	if err := os.WriteFile(names[0], b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// clMoveRowValues moves the value of each row of the table of the .cpart
// files of the shard in shardDir to the row after it, in the KV Store and
// with no mark, as a write that sets no mark does. Each row keeps its Row
// ID.
func clMoveRowValues(t *testing.T, shardDir string) {
	t.Helper()
	m, err := check.OpenMachine(vfs.OS{}, shardDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	parts := m.ColumnarParts()
	if len(parts) == 0 {
		t.Fatal("the shard holds no .cpart file")
	}
	span := tablekey.TableRowGroupSpan(parts[0].TableID)
	var keys, values [][]byte
	err = m.Tables.Scan(span.Start, span.End, func(key, value []byte) error {
		keys, values = append(keys, slices.Clone(key)), append(values, slices.Clone(value))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) < 2 {
		t.Fatalf("the table %d has %d rows, want at least 2", parts[0].TableID, len(keys))
	}
	// The value of a row is the tag 0, the Row ID as a varint, and the
	// fields of the columns: the move keeps the Row ID of each row.
	split := func(value []byte) int {
		_, n := binary.Uvarint(value[1:])
		if value[0] != 0 || n <= 0 {
			t.Fatalf("the value %x of a row has no Row ID", value)
		}
		return 1 + n
	}
	var b kv.Batch
	for i, key := range keys {
		next := values[(i+1)%len(values)]
		b.Set(key, slices.Concat(values[i][:split(values[i])], next[split(next):]))
	}
	if err := m.Tables.Write(&b); err != nil {
		t.Fatal(err)
	}
	if err := m.Tables.Flush(); err != nil {
		t.Fatal(err)
	}
}

// TestColumnarStateCheckPassesALateInsert runs the script of clScript with
// a Transaction that inserts a row of clGlob, and commits after a bulk
// insert of clGlob that its client sends between, and after the seal of the
// rows of the bulk insert. The Row ID of the row of the Transaction is below
// those of the bulk insert, so the seal raises the watermark over it before
// the row is there, and its commit marks it: a late insert. The state of the
// stop has a mark of clGlob and passes the checks of the projection, with
// the check of the state of the node.
func TestColumnarStateCheckPassesALateInsert(t *testing.T) {
	dataDir, mr, _ := clServerRun(t, clScript(func(p *workload.Planner, rng *rand.Rand, lo int64) []workload.TxOp {
		late := lo + workload.CLRows
		w := p.Writer()
		p.Markers++
		m := p.Markers
		bulk := workload.ExecuteTxOp("", p.Marked([]history.Step{p.CLRows(rng, late+1)})...)
		settle := clSettle(late + 1)
		settle.AwaitParts = 2
		return []workload.TxOp{workload.BetweenTxOp("",
			[]history.Step{{SQL: "INSERT INTO " + workload.CLGlob + " (id, n, s, w) VALUES ($p1, 1, 'a', $p2)", Params: []history.Value{history.Int64Value(late), w}}},
			workload.NewBetweenPlain(bulk, settle),
			func([]history.StepResult) ([]history.Step, bool) {
				return []history.Step{workload.MarkerStep(m)}, false
			},
		), clSettle(lo)}
	}))
	_, _, vs, err := openStopAllChecked(dataDir, mr.byShard, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) > 0 {
		t.Fatalf("the checks of the projection reported %v, want none", vs)
	}
	m, err := check.OpenMachine(vfs.OS{}, node.ShardDir(dataDir, shardmap.GlobalID), nil)
	if err != nil {
		t.Fatal(err)
	}
	parts := m.ColumnarParts()
	marks := 0
	if len(parts) > 0 {
		span := tablekey.ColumnarMarkGroupSpan(parts[0].TableID)
		err = m.Tables.Scan(span.Start, span.End, func(_, _ []byte) error {
			marks++
			return nil
		})
	}
	if err = errors.Join(err, m.Close()); err != nil {
		t.Fatal(err)
	}
	if len(parts) < 2 || marks == 0 {
		t.Fatalf("the Global Shard holds %d .cpart files and %d chunks of marks, want 2 files and a mark of the late insert", len(parts), marks)
	}
}
