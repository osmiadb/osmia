//go:build osmiatest

package node

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// cpartFS returns a disk on fsys that counts in read the bytes that its
// readers read from the .cpart files.
func cpartFS(fsys vfs.FS, read *atomic.Int64) vfs.FS {
	count := func(n int, err error) (int, error) {
		read.Add(int64(n))
		return n, err
	}
	return &vfstest.HookFS{Base: fsys, OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil || !strings.HasSuffix(name, ".cpart") {
			return f, err
		}
		return &vfstest.HookFile{
			Base:     f,
			OnRead:   func(base vfs.File, p []byte) (int, error) { return count(base.Read(p)) },
			OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) { return count(base.ReadAt(p, off)) },
		}, nil
	}}
}

// openCountedNode opens a node as openColNodeWith does, on a disk that
// counts the bytes that it reads from the .cpart files in the counter that
// it returns.
func openCountedNode(t *testing.T, sealRows int64) (*colNode, *atomic.Int64) {
	t.Helper()
	read := &atomic.Int64{}
	c := openColNodeWith(t, func(fsys vfs.FS) vfs.FS { return cpartFS(fsys, read) }, sealRows)
	return c, read
}

// query runs sql as a query of tn, and returns its rows as text, and the
// reason of its error.
func (c *colNode) query(tn tenant.Key, sql string) ([]string, string) {
	c.t.Helper()
	var rows collectRows
	if err := c.p.Query(c.t.Context(), tn, sql, nil, &rows); err != nil {
		var e *dberr.Error
		if !errors.As(err, &e) {
			c.t.Fatalf("%s: %v", sql, err)
		}
		return nil, fmt.Sprint(e.Reason())
	}
	out := make([]string, len(rows.rows))
	for i, r := range rows.rows {
		out[i] = fmt.Sprint(r)
	}
	return out, ""
}

// sealAll runs passes of the Columnar Store until the files of the shard sh
// hold rows rows. The steps of the Columnar Store and of the KV Store take
// turns on the Pool, and a step waits for the pace of the bytes of the
// steps before it, on the time that passes, which the virtual clock reads
// from the real clock too: so a pass can wait for a turn after the
// executor is quiet, and sealAll moves the virtual clock through the
// deadlines of the waits.
func (c *colNode) sealAll(sh *shardUnit, rows uint64) {
	c.t.Helper()
	sealed := func() uint64 {
		var n uint64
		for _, p := range parts(sh) {
			n += p.Meta.GetRowCount()
		}
		return n
	}
	c.run()
	for range 100 {
		if sealed() == rows {
			return
		}
		backgroundtest.RunFor(c.t, c.n.o.Executor, c.vc, colbuild.PassInterval)
		if len(*c.codes) != 0 {
			c.t.Fatalf("the process stopped with the exit codes %v", *c.codes)
		}
	}
	c.t.Fatalf("the files of the shard hold %d rows after 100 passes, want %d", sealed(), rows)
}

// TestARangeAggregateOverSealedRowsReadsTheFilesAlone seals more than
// 10,000 rows of a table with a BYTES column of 16 bytes, and of 16 KiB, in
// two nodes, warms the KV block cache with reads of some rows by their keys,
// and runs a range aggregate that does not read the BYTES column. The
// aggregate reads the same bytes of the .cpart files for each size, and
// reads no block of the KV Store: the block cache drops no block, and the
// reads of the keys after it find each block that they found before.
func TestARangeAggregateOverSealedRowsReadsTheFilesAlone(t *testing.T) {
	const rows = 10_240
	agg := "SELECT count(*) AS c, sum(v) AS s, min(id) AS lo, max(id) AS hi FROM facts WHERE v >= 0"
	read := map[int]int64{}
	results := map[int][]string{}
	for _, size := range []int{16, 16 << 10} {
		c, cpart := openCountedNode(t, 64)
		c.ddl("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE TABLE facts (tn tk_string, id INT64, v INT64, s STRING, b Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)")
		tns, shards := c.tenants(1, true)
		tn, sh := tns[0], shards[0]
		blob := queryprocessor.ParamMap{"b": {State: bind.ParamValue, Value: types.BytesValue(strings.Repeat("b", size))}}
		// A seal during the writes would split the rows into files at
		// points that depend on the pace of the steps, which the size of
		// the rows changes: so the maintenance tasks, the seals among
		// them, wait until the writes end.
		c.n.o.Executor.Pause(background.Maintenance)
		for lo := 0; lo < rows; lo += 256 {
			var values []string
			for id := lo; id < lo+256; id++ {
				values = append(values, fmt.Sprintf("(%d, %d, 's%d', $b)", id, id%1000, id%7))
			}
			if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{{SQL: "INSERT INTO facts (id, v, s, b) VALUES " + strings.Join(values, ", "), Params: blob}}, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		c.n.o.Executor.Resume(background.Maintenance)
		c.sealAll(sh, rows)
		tid := ids.ObjectID(c.tableID(sh))
		tnID, ok := tn.Get()
		if !ok {
			t.Fatalf("tenant key %v has no ID", tn)
		}
		kt := keyspace.ForTenant(tn.TypeID(), tnID)
		// Pause Maintenance and Autonomous background task classes while
		// warming the cache and measuring pool counters so background tasks
		// (columnar steps, KV compactions, checkpoints, upkeep, and stream
		// transitions) cannot read KV blocks or .cpart files during the
		// window. Pause does not stop background Stages such as kv flush.
		func() {
			defer pauseBackgroundTasks(c.n.o.Executor)()
			// Checkpoint while tasks are paused so the unpaused checkpoint
			// stage cannot flush the columnar watermark key between warming
			// and measuring.
			if err := c.n.checkpointer.Checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
			// The reads of some rows by their keys, twice, warm the block cache.
			warm := func() {
				for id := 0; id < rows; id += 97 {
					if got, reason := c.query(tn, fmt.Sprintf("SELECT id, byte_length(b) FROM facts WHERE id = %d", id)); len(got) != 1 || reason != "" {
						t.Fatalf("the read of the row %d gives %v, %q", id, got, reason)
					}
				}
			}
			warm()
			warm()
			// The aggregate also reads the columnar watermark of the tenant,
			// which the reads by key do not read. Read it here, so that its
			// block is in the cache. The aggregate itself does not run before
			// the measurement, so a scan of the table rows in the KV Store
			// still reads blocks that the cache does not hold.
			v, err := sh.machine.Views().View()
			if err != nil {
				t.Fatalf("open view for columnar watermark: %v", err)
			}
			wm, err := v.ColumnarWatermark(tid, kt)
			if cerr := errors.Join(err, v.Close()); cerr != nil {
				t.Fatalf("warm columnar watermark: %v", cerr)
			}
			if wm.GetSealedRowId() != rows {
				t.Fatalf("sealed watermark row ID = %d, want %d", wm.GetSealedRowId(), rows)
			}
			before := c.n.pool.Stats()
			cpart.Store(0)
			got, reason := c.query(tn, agg)
			after := c.n.pool.Stats()
			if reason != "" || len(got) != 1 {
				t.Fatalf("%s gives %v, %q", agg, got, reason)
			}
			results[size], read[size] = got, cpart.Load()
			if size == 16<<10 && (before.BlockHits == 0 || before.CacheBytes == 0) {
				t.Fatalf("the reads by the keys of the rows of 16 KiB find no block in the cache: %+v", before)
			}
			if after.BlockDrops != before.BlockDrops || after.BlockMisses != before.BlockMisses {
				t.Errorf("with BYTES of %d bytes, the aggregate drops %d blocks of the KV block cache and reads %d blocks, want none", size, after.BlockDrops-before.BlockDrops, after.BlockMisses-before.BlockMisses)
			}
			warm()
			if again := c.n.pool.Stats(); again.BlockMisses != after.BlockMisses || again.BlockDrops != after.BlockDrops {
				t.Errorf("with BYTES of %d bytes, the reads by the keys after the aggregate read %d blocks that the cache held before", size, again.BlockMisses-after.BlockMisses)
			}
		}()
	}
	if read[16] == 0 || read[16] != read[16<<10] {
		t.Errorf("the aggregate reads %v bytes of the .cpart files for the BYTES of each size, want the same bytes", read)
	}
	if fmt.Sprint(results[16]) != fmt.Sprint(results[16<<10]) {
		t.Errorf("the aggregate gives %v and %v", results[16], results[16<<10])
	}
}

// TestATenantConstantLinkReadsTheFiles seals the rows of two tenants of a
// table whose WHERE reads a link of its tenant column, and reads them with
// a node that seals none of them. A comparison of arithmetic whose operand
// reads the link skips each Row Group whose values it cannot keep, and a
// GROUP BY reads the files, with the result and the error of the node with
// no file.
func TestATenantConstantLinkReadsTheFiles(t *testing.T) {
	ddl := []string{
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE plans (tn tk_string, off INT64, PRIMARY KEY (tn)) TENANT KEY (tn)",
		"CREATE TABLE ev (tn tk_string, id INT64, k INT64, v INT64, PRIMARY KEY (id), LINK plan (tn) TO plans) TENANT KEY (tn)",
	}
	// load fills the tables of c, and returns the tenants: the tenant 0
	// has an offset of 10, the tenant 1 an offset that overflows v + off,
	// and the tenant 2 no plan.
	load := func(c *colNode) []tenant.Key {
		c.ddl(ddl...)
		tns, _ := c.tenants(3, true)
		for i, off := range []string{"10", "9223372036854775000", ""} {
			if off != "" {
				c.exec(tns[i], "INSERT INTO plans (off) VALUES ("+off+")")
			}
			var values []string
			for id := range 300 {
				values = append(values, fmt.Sprintf("(%d, %d, %d)", 1000*i+id, id%4, id))
			}
			c.exec(tns[i], "INSERT INTO ev (id, k, v) VALUES "+strings.Join(values, ", "))
		}
		c.run()
		return tns
	}
	plain := openColNodeWith(t, nil, 1<<40)
	tns := load(plain)
	for _, q := range []struct {
		sql  string
		none bool
	}{
		{"SELECT count(*) AS c FROM ev WHERE v + plan.off < -90", true},
		{"SELECT id FROM ev WHERE v + plan.off < -90", true},
		{"SELECT count(*) AS c FROM ev WHERE v + plan.off > 200", false},
		{"SELECT count(*) AS c FROM ev WHERE v >= plan.off", false},
		{"SELECT count(*) AS c FROM ev WHERE v < plan.off - 100", true},
		{"SELECT k, count(*) AS c, sum(v) AS s FROM ev WHERE v < plan.off GROUP BY k", false},
		{"SELECT k, count(*) AS c FROM ev WHERE v + plan.off < -90 GROUP BY k", true},
	} {
		// A node of its own for each query reads the files that the query
		// reads, and no chunk that an earlier query read.
		sealed, cpart := openCountedNode(t, 64)
		if got := load(sealed); !slices.Equal(got, tns) {
			t.Fatalf("the nodes have the tenants %v and %v", got, tns)
		}
		func() {
			defer pauseBackgroundTasks(sealed.n.o.Executor)()
			for i, tn := range tns {
				want, wantReason := plain.query(tn, q.sql)
				cpart.Store(0)
				got, reason := sealed.query(tn, q.sql)
				slices.Sort(want)
				slices.Sort(got)
				if !slices.Equal(got, want) || reason != wantReason {
					t.Errorf("tenant %d: %s gives %v, %q over the files, and %v, %q over the KV Store", i, q.sql, got, reason, want, wantReason)
				}
				// The tenant 0 skips every Row Group of a term that no row
				// keeps, and reads the files otherwise.
				if read := cpart.Load(); i == 0 && (read == 0) != q.none {
					t.Errorf("tenant %d: %s reads %d bytes of the files, want none: %v", i, q.sql, read, q.none)
				}
			}
		}()
	}
}

// TestAReadOfTheFilesReadsTheLinksThatTheKVStoreReads seals the rows of a
// tenant of a table whose WHERE reads a link of its tenant column, and runs
// queries in writable interactive transactions, each of which another
// transaction then changes the target of the link under. A query over the
// files reads the target of the link only when the query over the KV Store
// does: when the evaluation of WHERE on a row reaches it. So the
// transaction commits, or fails with TX_CONFLICT, as it does with no file:
// an operand of OR or of AND that the evaluation does not reach, a term of
// the tenant column that keeps no row of the tenant, and a tenant with no
// row read no target.
func TestAReadOfTheFilesReadsTheLinksThatTheKVStoreReads(t *testing.T) {
	ddl := []string{
		"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE plans (tn tk_string, off INT64, PRIMARY KEY (tn)) TENANT KEY (tn)",
		"CREATE TABLE ev (tn tk_string, id INT64, v INT64, PRIMARY KEY (id), LINK plan (tn) TO plans) TENANT KEY (tn)",
		"CREATE TABLE marks (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	}
	// load fills the tables of c, and returns the tenants: the tenant 0 has
	// 300 rows of ev, each with v = 1, and the tenant 1 none. Each has a
	// plan.
	load := func(c *colNode) []tenant.Key {
		c.ddl(ddl...)
		tns, shards := c.tenants(2, true)
		for _, tn := range tns {
			c.exec(tn, "INSERT INTO plans (off) VALUES (10)")
		}
		var values []string
		for id := range 300 {
			values = append(values, fmt.Sprintf("(%d, 1)", id))
		}
		c.exec(tns[0], "INSERT INTO ev (id, v) VALUES "+strings.Join(values, ", "))
		if c.sealRows < 300 {
			c.sealAll(shards[0], 300)
		} else {
			c.run()
		}
		return tns
	}
	// commit runs sql in a transaction of tn, changes the plan of tn in
	// another transaction, writes a row, and commits. It returns the reason
	// of the error of the transaction.
	mark := 0
	commit := func(c *colNode, tn tenant.Key, sql string) string {
		t.Helper()
		mark++
		err := c.p.Transaction(t.Context(), queryprocessor.Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
			if _, err := it.Execute(queryprocessor.Step{SQL: sql}); err != nil {
				return queryprocessor.Rollback, err
			}
			c.exec(tn, "UPDATE plans SET off = off + 1")
			if _, err := it.Execute(queryprocessor.Step{SQL: fmt.Sprintf("INSERT INTO marks (id) VALUES (%d)", mark)}); err != nil {
				return queryprocessor.Rollback, err
			}
			return queryprocessor.Commit, nil
		})
		if err == nil {
			return ""
		}
		var e *dberr.Error
		if !errors.As(err, &e) {
			t.Fatalf("%s: %v", sql, err)
		}
		return fmt.Sprint(e.Reason())
	}
	plain := openColNodeWith(t, nil, 1<<40)
	tns := load(plain)
	for _, q := range []struct {
		sql    string
		tenant int
		// files is true when the query reads the files, and conflict when
		// it reads the plan.
		files, conflict bool
	}{
		{"SELECT count(*) AS c FROM ev WHERE (v = 1 OR v = plan.off)", 0, true, false},
		{"SELECT count(*) AS c FROM ev WHERE NOT (v = 0 AND v = plan.off)", 0, true, false},
		{"SELECT id FROM ev WHERE (v = 1 OR v = plan.off)", 0, true, false},
		{"SELECT count(*) AS c FROM ev WHERE v = plan.off AND tn = 'other'", 0, false, false},
		{"SELECT count(*) AS c FROM ev WHERE v + plan.off < 100 AND tn = 'other'", 0, false, false},
		{"SELECT id FROM ev WHERE v = plan.off AND tn = 'other'", 0, false, false},
		{"SELECT count(*) AS c FROM ev WHERE v = plan.off", 1, false, false},
		{"SELECT count(*) AS c FROM ev WHERE v = 100 / (plan.off - plan.off)", 1, false, false},
		{"SELECT count(*) AS c FROM ev WHERE v + plan.off < 100", 1, false, false},
		{"SELECT count(*) AS c FROM ev WHERE v < plan.off", 0, true, true},
	} {
		// A node of its own for each query reads the files that the query
		// reads, and no chunk that an earlier query read.
		sealed, cpart := openCountedNode(t, 64)
		if got := load(sealed); !slices.Equal(got, tns) {
			t.Fatalf("the nodes have the tenants %v and %v", got, tns)
		}
		tn := tns[q.tenant]
		want := commit(plain, tn, q.sql)
		func() {
			defer pauseBackgroundTasks(sealed.n.o.Executor)()
			cpart.Store(0)
			got := commit(sealed, tn, q.sql)
			if got != want {
				t.Errorf("tenant %d: %s commits with the error %q over the files, and %q over the KV Store", q.tenant, q.sql, got, want)
			}
			if conflict := fmt.Sprint(reasons.TxConflict); (want == conflict) != q.conflict || want != conflict && want != "" {
				t.Errorf("tenant %d: %s commits with the error %q over the KV Store, want TX_CONFLICT: %v", q.tenant, q.sql, want, q.conflict)
			}
			if read := cpart.Load() > 0; read != q.files {
				t.Errorf("tenant %d: %s reads the files: %v, want %v", q.tenant, q.sql, read, q.files)
			}
		}()
	}
}

// TestPauseBackgroundTasksStopsMaintenanceAndAutonomousWindow verifies that
// pauseBackgroundTasks holds back both Maintenance tasks (such as the
// checkpoint task and columnar steps) and Autonomous tasks (such as stream
// transitions) when the node clock advances past both the stream sweep
// interval and checkpointTime, preventing background steps and KV block cache
// misses during the paused window.
func TestPauseBackgroundTasksStopsMaintenanceAndAutonomousWindow(t *testing.T) {
	c, _ := openCountedNode(t, 64)
	c.ddl("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE facts (tn tk_string, id INT64, v INT64, b Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)")
	// Run background tasks once before touching the tenant shard so the
	// stream transition task caches the shard catalog at the pre-DDL version.
	c.run()
	tns, _ := c.tenants(1, true)
	tn := tns[0]
	blob := queryprocessor.ParamMap{"b": {State: bind.ParamValue, Value: types.BytesValue(strings.Repeat("b", 16<<10))}}
	for id := range 16 {
		if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{{
			SQL:    fmt.Sprintf("INSERT INTO facts (id, v, b) VALUES (%d, %d, $b)", id, id),
			Params: blob,
		}}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.n.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	advance := max(checkpointTime, streamupkeep.SweepIntervalDuration()) + time.Minute
	func() {
		defer pauseBackgroundTasks(c.n.o.Executor)()
		// Warm data blocks so the catalog block evicted by the larger row
		// reads would miss the KV block cache if stream transitions ran.
		for range 2 {
			for id := range 16 {
				if got, reason := c.query(tn, fmt.Sprintf("SELECT id, byte_length(b) FROM facts WHERE id = %d", id)); len(got) != 1 || reason != "" {
					t.Fatalf("the read of row %d gives %v, %q", id, got, reason)
				}
			}
		}
		// Write one row so the checkpoint and the columnar steps are also due
		// once the clock advances past checkpointTime.
		if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{{
			SQL: "INSERT INTO facts (id, v, b) VALUES (100, 100, NULL)",
		}}, nil, nil); err != nil {
			t.Fatal(err)
		}
		c.n.o.Executor.RunUntilQuiet()
		before := c.n.pool.Stats()
		if before.CacheBytes == 0 {
			t.Fatalf("expected non-zero block cache after warm-up, got %+v", before)
		}
		ran := backgroundtest.RunFor(t, c.n.o.Executor, c.vc, advance)
		after := c.n.pool.Stats()
		if len(ran) != 0 {
			t.Errorf("background steps ran during paused window: %v, want none", ran)
		}
		if after.BlockMisses != before.BlockMisses || after.BlockDrops != before.BlockDrops {
			t.Errorf("paused window changed block cache counters: misses %d -> %d, drops %d -> %d", before.BlockMisses, after.BlockMisses, before.BlockDrops, after.BlockDrops)
		}
	}()
	afterResume := c.n.o.Executor.RunUntilQuiet()
	if afterResume[c.n.streamUpkeep.TransitionsName()] == 0 {
		t.Errorf("expected %q to run after resume (ran=%v)", c.n.streamUpkeep.TransitionsName(), afterResume)
	}
	if afterResume["checkpoint"] == 0 {
		t.Errorf("expected the checkpoint task to run after resume (ran=%v)", afterResume)
	}
}
