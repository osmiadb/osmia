//go:build osmiatest

package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// limitedDisk is an FS whose disk has the free space avail.
type limitedDisk struct {
	vfstest.HookFS
	avail atomic.Uint64
}

func newLimitedDisk(avail uint64) *limitedDisk {
	d := &limitedDisk{}
	d.avail.Store(avail)
	d.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnStatfs: func(base vfs.FS, name string) (vfs.DiskSpace, error) {
		space, err := base.Statfs(name)
		space.Avail = d.avail.Load()
		return space, err
	}}
	return d
}

// colNode is a node of the tests of the Columnar Store, on a virtual clock.
type colNode struct {
	t        *testing.T
	n        *Node
	p        *queryprocessor.Processor
	vc       *clock.Virtual
	disk     *limitedDisk
	reg      *metrics.Registry
	codes    *[]int
	sealRows int64
}

// openColNode opens a node on a disk in memory with a lot of free space,
// whose seals copy the rows of a table from 64 unsealed rows, and leads it.
func openColNode(t *testing.T) *colNode {
	t.Helper()
	c := openColNodeWith(t, nil, 64)
	c.createFacts()
	return c
}

// createFacts creates the tenant type tk_string and the table facts.
func (c *colNode) createFacts() {
	c.t.Helper()
	c.ddl("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE facts (tn tk_string, id INT64, v INT64, s STRING, d DECIMAL(10, 2), ts TIMESTAMP, b Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)")
}

// openColNodeWith opens a node as openColNode does, with no table, on the
// disk that wrap makes of the disk in memory when wrap is not nil, whose
// seals copy the rows of a table from sealRows unsealed rows.
func openColNodeWith(t *testing.T, wrap func(vfs.FS) vfs.FS, sealRows int64) *colNode {
	t.Helper()
	h, _, codes := testHalter()
	disk := newLimitedDisk(1 << 40)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	vc := clock.NewVirtual(clock.Real{})
	var fsys vfs.FS = disk
	if wrap != nil {
		fsys = wrap(disk)
	}
	n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: vc, Stop: h.Stop, Metrics: reg}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	n.columnar.SetSealRows(sealRows)
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	c := &colNode{t: t, n: n, p: p, vc: vc, disk: disk, reg: reg, codes: codes, sealRows: sealRows}
	t.Cleanup(func() {
		disk.avail.Store(1 << 40)
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *codes)
		}
	})
	return c
}

// ddl runs the statements in one catalog transaction.
func (c *colNode) ddl(sql ...string) {
	c.t.Helper()
	if err := ddlOn(c.t.Context(), c.p, sql...); err != nil {
		c.t.Fatalf("run %v: %v", sql, err)
	}
}

// exec runs the statements in one transaction of the tenant tn.
func (c *colNode) exec(tn tenant.Key, sql ...string) {
	c.t.Helper()
	if err := execOn(c.t.Context(), c.p, tn, sql...); err != nil {
		c.t.Fatalf("run %v: %v", sql, err)
	}
}

// insert inserts the rows of the IDs from lo up to hi-1 of the tenant tn.
func (c *colNode) insert(tn tenant.Key, lo, hi int) {
	c.t.Helper()
	var values []string
	for id := lo; id < hi; id++ {
		values = append(values, fmt.Sprintf("(%d, %d, 's%d', %d.25, TIMESTAMP '2026-01-01T00:00:00Z')", id, id*10, id, id))
	}
	c.exec(tn, "INSERT INTO facts (id, v, s, d, ts) VALUES "+strings.Join(values, ", "))
}

// run moves the virtual clock by the interval between two passes, wakes
// the steps of the Columnar Store, and runs the executor until it is quiet,
// so that a pass starts after the writes before it.
func (c *colNode) run() {
	c.t.Helper()
	runColumnar(c.t, c.n, c.vc)
	if len(*c.codes) != 0 {
		c.t.Fatalf("the process stopped with the exit codes %v", *c.codes)
	}
}

// runColumnar moves vc by the interval between two passes, wakes the steps
// of the Columnar Store of n, and runs the executor of n until it is quiet.
func runColumnar(t *testing.T, n *Node, vc *clock.Virtual) {
	t.Helper()
	if _, err := vc.Advance(colbuild.PassInterval); err != nil {
		t.Fatal(err)
	}
	n.columnar.Wake()
	n.o.Executor.RunUntilQuiet()
}

// tenantOn returns a tenant of tk_string whose rows are on the Data Shard
// of the index i of the tenants that it tries, and the shard.
func (c *colNode) tenants(n int, sameShard bool) ([]tenant.Key, []*shardUnit) {
	c.t.Helper()
	typeID := tkTenant(c.t, c.p, "x").TypeID()
	sm := shardmap.Default()
	var keys []tenant.Key
	var shards []*shardUnit
	for i := 0; len(keys) < n && i < 1000; i++ {
		raw := fmt.Sprintf("tenant-%03d", i)
		sid := sm.ShardForTenant(typeID, raw)
		if len(shards) > 0 && (sid == shards[0].id) != sameShard {
			continue
		}
		tn, err := tenant.Parse(typeID, raw, "the tenant ID")
		if err != nil {
			c.t.Fatal(err)
		}
		keys, shards = append(keys, tn), append(shards, c.n.byID[sid])
	}
	if len(keys) < n {
		c.t.Fatalf("found %d tenants, want %d", len(keys), n)
	}
	return keys, shards
}

// tableID returns the ID of the table facts.
func (c *colNode) tableID(sh *shardUnit) uint64 {
	c.t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			c.t.Error(err)
		}
	}()
	defs, err := colproj.Tables(v)
	if err != nil || len(defs) != 1 {
		c.t.Fatalf("the shard has the tables %v, %v, want facts", defs, err)
	}
	return uint64(defs[0].ID)
}

// cpartRow is a row of a .cpart file: the Row ID and the values of v and of
// s.
type cpartRow struct {
	rowID uint64
	v     int64
	s     string
}

// readParts returns the rows of the files of the table on the shard, and
// the columns of the files.
func (c *colNode) readParts(sh *shardUnit) []cpartRow {
	c.t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			c.t.Error(err)
		}
	}()
	var out []cpartRow
	var b colpart.ColBatch
	// The columns v and s have the IDs 3 and 4.
	for _, p := range v.TableProjection(ids.ObjectID(c.tableID(sh))).Parts() {
		for rg := range p.RowGroups() {
			r, err := p.RowGroup(rg)
			if err != nil {
				c.t.Fatal(err)
			}
			for start := 0; start < r.Rows(); start += colpart.MaxBatchRows {
				n := min(colpart.MaxBatchRows, r.Rows()-start)
				if err := r.Read(&b, start, n, []ids.ColumnID{3, 4}, colpart.SysAll); err != nil {
					c.t.Fatal(err)
				}
				for i := range n {
					out = append(out, cpartRow{rowID: uint64(b.RowIDs[i]), v: b.Cols[0].Int64s[i], s: string(b.Cols[1].Strings.At(i))})
				}
			}
		}
	}
	return out
}

// parts returns the live files of the shard.
func parts(sh *shardUnit) []statemachine.ColumnarPart { return sh.machine.ColumnarParts() }

// metric returns the value of the line of the metric name of /metrics.
func (c *colNode) metric(name string) string {
	c.t.Helper()
	line := scrapeMetricLines(c.t, c.reg)[name]
	return line
}

// TestASealAndARewriteFollowTheRowsOfSQL seals the rows of a table of a
// tenant, writes rows of it, and rewrites the file: each file holds the
// values that SQL wrote, and each step counts in the metrics.
func TestASealAndARewriteFollowTheRowsOfSQL(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 40)
	c.run()
	if got := parts(sh); len(got) != 0 {
		t.Fatalf("after 40 rows the shard has the files %v, want none: a table under the threshold has no file", got)
	}
	sealed := testport.SceneCount("cpart_sealed")
	c.insert(tn, 40, 100)
	c.run()
	if got := testport.SceneCount("cpart_sealed") - sealed; testport.Enabled && got != 1 {
		t.Errorf("the scene cpart_sealed happened %d times, want 1", got)
	}
	ps := parts(sh)
	if len(ps) != 1 || ps[0].Meta.GetRowCount() != 100 || !ps[0].Meta.GetSingleTenant() {
		t.Fatalf("after 100 rows the shard has the files %v, want one file of the 100 rows", ps)
	}
	rows := c.readParts(sh)
	for i, r := range rows {
		if r.rowID != uint64(i+1) || r.v != int64(i*10) || r.s != fmt.Sprintf("s%d", i) {
			t.Fatalf("the row %d of the file is %+v, want the Row ID %d with %d and s%d", i, r, i+1, i*10, i)
		}
	}
	if got := c.metric("osmia_columnar_parts"); got != "osmia_columnar_parts 1" {
		t.Errorf("/metrics has %q, want one file", got)
	}
	if got := c.metric(`osmia_columnar_step_bytes_total{kind="seal"}`); got == "" || strings.HasSuffix(got, " 0") {
		t.Errorf("/metrics has %q, want the bytes of the seal", got)
	}

	c.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 25", "DELETE FROM facts WHERE id = 99")
	if got := parts(sh)[0].Meta.GetMarkedRows(); got != 26 {
		t.Fatalf("after the writes the file has %d marked rows, want 26", got)
	}
	rewritten := testport.SceneCount("cpart_rewritten")
	c.run()
	if got := testport.SceneCount("cpart_rewritten") - rewritten; testport.Enabled && got != 1 {
		t.Errorf("the scene cpart_rewritten happened %d times, want 1", got)
	}
	ps = parts(sh)
	if len(ps) != 1 || ps[0].Hash == [sha256.Size]byte{} || ps[0].Meta.GetRowCount() != 99 || ps[0].Meta.GetMarkedRows() != 0 {
		t.Fatalf("after the rewrite the shard has the files %v, want one file of the 99 rows with no mark", ps)
	}
	rows = c.readParts(sh)
	for i, r := range rows {
		want := int64(i * 10)
		if i < 25 {
			want++
		}
		if r.v != want {
			t.Fatalf("after the rewrite the row %d of the file has %d, want %d", r.rowID, r.v, want)
		}
	}
	if got := c.metric(`osmia_columnar_step_bytes_total{kind="rewrite"}`); got == "" || strings.HasSuffix(got, " 0") {
		t.Errorf("/metrics has %q, want the bytes of the rewrite", got)
	}
}

// TestPurgeTruncateAndDropRemoveTheRowsFromTheFiles seals two tenants on
// one shard into one file and a third tenant into a file of its own, and
// then removes rows: a PURGE TENANT of one of the two tenants flags their
// file, whose rewrite leaves only the rows of the other, a TRUNCATE TABLE
// of the third tenant retires its file at once, and a DROP TABLE retires
// every file.
func TestPurgeTruncateAndDropRemoveTheRowsFromTheFiles(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(3, true)
	sh := shards[0]
	c.insert(tns[0], 0, 40)
	c.insert(tns[1], 100, 140)
	c.run()
	if ps := parts(sh); len(ps) != 1 || ps[0].Meta.GetSingleTenant() || ps[0].Meta.GetRowCount() != 80 {
		t.Fatalf("the shard has the files %v, want one file of both tenants", ps)
	}
	mixedSize := parts(sh)[0].Meta.GetSizeBytes()
	c.insert(tns[2], 200, 280)
	c.run()
	if ps := parts(sh); len(ps) != 2 {
		t.Fatalf("the shard has the files %v, want 2", ps)
	}

	// A rewrite between the purge and the checks of the metrics would leave
	// no file with deleted data, so the maintenance tasks wait until the
	// checks end.
	c.n.o.Executor.Pause(background.Maintenance)
	c.exec(tns[0], "PURGE TENANT")
	if got := c.metric("osmia_columnar_deleted_data_parts"); got != "osmia_columnar_deleted_data_parts 1" {
		t.Errorf("after the purge /metrics has %q, want one file with deleted data", got)
	}
	if _, err := c.vc.Advance(time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := c.metric("osmia_columnar_deleted_data_oldest_age_seconds"); !strings.HasPrefix(got, "osmia_columnar_deleted_data_oldest_age_seconds ") || got == "osmia_columnar_deleted_data_oldest_age_seconds 0" {
		t.Errorf("after the purge /metrics has %q, want the age of the purge", got)
	}
	c.n.o.Executor.Resume(background.Maintenance)
	c.run()
	if got := c.metric("osmia_columnar_deleted_data_parts"); got != "osmia_columnar_deleted_data_parts 0" {
		t.Errorf("after the rewrite /metrics has %q, want no file with deleted data", got)
	}
	ps := parts(sh)
	if len(ps) != 2 || !ps[0].Meta.GetSingleTenant() || !ps[1].Meta.GetSingleTenant() {
		t.Fatalf("after the rewrite the shard has the files %v, want a file of each tenant that stays", ps)
	}
	for _, p := range ps {
		if p.Meta.GetRowCount() == 40 && p.Meta.GetSizeBytes() >= mixedSize {
			t.Errorf("the rewritten file has %d bytes, want less than the %d bytes of the file with the purged rows", p.Meta.GetSizeBytes(), mixedSize)
		}
	}

	unlinked := testport.SceneCount("cpart_single_tenant_unlinked")
	c.exec(tns[2], "TRUNCATE TABLE facts")
	if got := testport.SceneCount("cpart_single_tenant_unlinked") - unlinked; testport.Enabled && got != 1 {
		t.Errorf("the scene cpart_single_tenant_unlinked happened %d times, want 1", got)
	}
	if ps := parts(sh); len(ps) != 1 {
		t.Fatalf("after the truncate the shard has the files %v, want the file of the tenant that stays", ps)
	}

	c.ddl("DROP TABLE facts")
	ver, err := c.n.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.n.syncer.SyncAllTo(t.Context(), ver); err != nil {
		t.Fatal(err)
	}
	if ps := parts(sh); len(ps) != 0 {
		t.Fatalf("after the drop the shard has the files %v, want none", ps)
	}
	c.n.checkpointNow(t)
	if got := c.metric("osmia_columnar_size_bytes"); got != "osmia_columnar_size_bytes 0" {
		t.Errorf("after the drop /metrics has %q, want no bytes", got)
	}
}

// columnarMustStats returns the numbers of the metrics of the Columnar
// Stores of n.
func (n *Node) columnarMustStats(t *testing.T) metrics.Columnar {
	t.Helper()
	s, err := n.columnar.Metrics()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// checkpointNow makes a checkpoint of each shard of n.
func (n *Node) checkpointNow(t *testing.T) {
	t.Helper()
	if err := n.checkpointer.Checkpoint(); err != nil {
		t.Fatal(err)
	}
}

// TestAFullDiskPausesTheSealsAndNotTheRewrites fills the disk: a seal does
// not run, and a rewrite of a file with purged rows still runs and frees
// the space of the purged rows.
func TestAFullDiskPausesTheSealsAndNotTheRewrites(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(2, true)
	sh := shards[0]
	c.insert(tns[0], 0, 40)
	c.insert(tns[1], 100, 140)
	if err := c.n.RefreshDiskSpace(); err != nil {
		t.Fatal(err)
	}
	stop := uint64(c.n.diskMon.StopBytes())
	c.disk.avail.Store(stop - 1)
	if err := c.n.RefreshDiskSpace(); err != nil {
		t.Fatal(err)
	}
	c.run()
	if ps := parts(sh); len(ps) != 0 {
		t.Fatalf("with a full disk the shard has the files %v, want none", ps)
	}
	stop = uint64(c.n.diskMon.StopBytes())
	c.disk.avail.Store(stop)
	if err := c.n.RefreshDiskSpace(); err != nil {
		t.Fatal(err)
	}
	c.run()
	if ps := parts(sh); len(ps) != 1 {
		t.Fatalf("with free space the shard has the files %v, want one", ps)
	}
	before := c.n.columnarMustStats(t).SizeBytes
	// Sealing the file above can raise disk_write_stop_bytes; restore free space
	// while inserting the unsealed rows that must stay unsealed once full again.
	c.disk.avail.Store(1 << 40)
	if err := c.n.RefreshDiskSpace(); err != nil {
		t.Fatal(err)
	}
	c.exec(tns[0], "PURGE TENANT")
	c.insert(tns[1], 140, 240)
	if err := c.n.RefreshDiskSpace(); err != nil {
		t.Fatal(err)
	}
	stop = uint64(c.n.diskMon.StopBytes())
	// Set free space well below the post-checkpoint stop threshold (so
	// flushing the memtable during the rewrite's checkpoint does not exit
	// DISK_FULL) yet above the rewrite workspace (SizeBytes + FrameOverheadBytes).
	c.disk.avail.Store(stop / 2)
	if err := c.n.RefreshDiskSpace(); err != nil {
		t.Fatal(err)
	}
	c.run()
	ps := parts(sh)
	if len(ps) != 1 || ps[0].Meta.GetRowCount() != 40 || ps[0].Meta.GetOldestDeletedAtMicros() != 0 {
		t.Fatalf("with a full disk the shard has the files %v, want the rewritten file of the 40 rows that stay, and no seal", ps)
	}
	c.n.checkpointNow(t)
	if after := c.n.columnarMustStats(t).SizeBytes; after >= before {
		t.Errorf("with a full disk the rewrite left %d bytes, want less than the %d bytes before the purge", after, before)
	}
}

// TestAnOldMarkMakesARewrite marks one row of a file, under the ratio of
// marked rows of a rewrite: the file is rewritten once its mark is older
// than markRewriteAge.
func TestAnOldMarkMakesARewrite(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	sh := shards[0]
	c.insert(tns[0], 0, 100)
	c.run()
	old := parts(sh)[0].Hash
	c.exec(tns[0], "UPDATE facts SET v = 0 WHERE id = 5")
	c.run()
	if ps := parts(sh); len(ps) != 1 || ps[0].Hash != old {
		t.Fatalf("after a new mark the shard has the files %v, want the same file", ps)
	}
	if _, err := c.vc.Advance(colbuild.MarkRewriteAge); err != nil {
		t.Fatal(err)
	}
	c.run()
	if ps := parts(sh); len(ps) != 1 || ps[0].Hash == old || ps[0].Meta.GetMarkedRows() != 0 {
		t.Fatalf("after the age of a mark the shard has the files %v, want a new file with no mark", ps)
	}
}

// TestTheFilesStayAcrossARestart closes a node with sealed rows and opens it
// again: the files are the same, and a later write marks a sealed row.
func TestTheFilesStayAcrossARestart(t *testing.T) {
	h, _, codes := testHalter()
	fsys := vfs.NewMem()
	vc := clock.NewVirtual(clock.Real{})
	open := func() (*Node, *queryprocessor.Processor) {
		n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: vc, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		n.columnar.SetSealRows(64)
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return n, p
	}
	n, p := open()
	c := &colNode{t: t, n: n, p: p, vc: vc, codes: codes, sealRows: 64}
	c.ddl("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE facts (tn tk_string, id INT64, v INT64, s STRING, d DECIMAL(10, 2), ts TIMESTAMP, b Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)")
	tns, shards := c.tenants(1, true)
	c.insert(tns[0], 0, 100)
	c.run()
	before := parts(shards[0])
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	n, p = open()
	defer func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Error(err)
		}
	}()
	c.n, c.p = n, p
	sh := n.byID[shards[0].id]
	after := parts(sh)
	if len(after) != 1 || after[0].Hash != before[0].Hash {
		t.Fatalf("after a restart the shard has the files %v, want %v", after, before)
	}
	names, err := fsys.List(filepath.Join(ShardDir("data", sh.id), "columnar"))
	if err != nil || len(names) != 1 || names[0] != fmt.Sprintf("%x.cpart", before[0].Hash) {
		t.Fatalf("after a restart the directory of the Columnar Store holds %v, %v", names, err)
	}
	c.exec(tns[0], "UPDATE facts SET v = 1 WHERE id = 3")
	if got := parts(sh)[0].Meta.GetMarkedRows(); got != 1 {
		t.Errorf("after a restart a write of a sealed row leaves %d marked rows, want 1", got)
	}
	if len(*codes) != 0 {
		t.Errorf("the process stopped with the exit codes %v", *codes)
	}
}

// TestASharedTableHasNoFile writes many rows of a SHARED table and of a
// table with no tenant column: only the table with no tenant column gets a
// file, on the Global Shard.
func TestASharedTableHasNoFile(t *testing.T) {
	c := openColNode(t)
	c.ddl("CREATE TABLE master (id INT64, v INT64, PRIMARY KEY (id)) SHARED", "CREATE TABLE global_facts (id INT64, v INT64, PRIMARY KEY (id))")
	var values []string
	for id := range 100 {
		values = append(values, fmt.Sprintf("(%d, %d)", id, id))
	}
	c.exec(tenant.Key{}, "INSERT INTO master (id, v) VALUES "+strings.Join(values, ", "), "INSERT INTO global_facts (id, v) VALUES "+strings.Join(values, ", "))
	c.run()
	ps := parts(c.n.global)
	if len(ps) != 1 || ps[0].Meta.GetRowCount() != 100 {
		t.Fatalf("the Global Shard has the files %v, want one file of global_facts", ps)
	}
	v, err := c.n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	defs, err := colproj.Tables(v)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range defs {
		if d.Shared {
			t.Errorf("colproj.Tables gives the SHARED table %d", d.ID)
		}
	}
	if !slices.ContainsFunc(defs, func(d *catalog.Table) bool { return ids.ObjectID(uint64(d.ID)) == ps[0].TableID && !d.HasTenant() }) {
		t.Errorf("the file is of the table %d, want global_facts", ps[0].TableID)
	}
}

// tableIDOf returns the ID of the table name in the catalog of v.
func (c *colNode) tableIDOf(v *statemachine.View, name string) uint64 {
	c.t.Helper()
	value, found, err := v.Get(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !found {
		c.t.Fatalf("read the name %s: %v, %t", name, err, found)
	}
	target, err := catalog.DecodeNameTarget(value)
	if err != nil {
		c.t.Fatal(err)
	}
	return uint64(target.ID)
}

// TestATruncateOfATableWithNoTenantColumnRetiresTheFiles seals the rows of
// a table with no tenant column and truncates it: the files go, and the
// rows that come after it, whose Row IDs follow the ones before, are sealed
// again.
func TestATruncateOfATableWithNoTenantColumnRetiresTheFiles(t *testing.T) {
	c := openColNode(t)
	c.ddl("CREATE TABLE global_facts (id INT64, v INT64, PRIMARY KEY (id))")
	insert := func() {
		var values []string
		for id := range 100 {
			values = append(values, fmt.Sprintf("(%d, %d)", id, id))
		}
		c.exec(tenant.Key{}, "INSERT INTO global_facts (id, v) VALUES "+strings.Join(values, ", "))
	}
	insert()
	c.run()
	if ps := parts(c.n.global); len(ps) != 1 {
		t.Fatalf("the Global Shard has the files %v, want one", ps)
	}
	c.exec(tenant.Key{}, "TRUNCATE TABLE global_facts")
	if ps := parts(c.n.global); len(ps) != 0 {
		t.Fatalf("after the truncate the Global Shard has the files %v, want none", ps)
	}
	// The row ID counter stays at 100 with no row: no seal runs, as the
	// table has no unsealed live row.
	c.run()
	v, err := c.n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	wm, err := v.ColumnarWatermark(ids.ObjectID(c.tableIDOf(v, "global_facts")), keyspace.NoTenant())
	err = errors.Join(err, v.Close())
	if err != nil || wm.GetSealedRowId() != 0 {
		t.Fatalf("after the truncate the watermark is %v, %v, want none", wm, err)
	}
	insert()
	c.run()
	ps := parts(c.n.global)
	if len(ps) != 1 || ps[0].Meta.GetMinRowId() != 101 || ps[0].Meta.GetRowCount() != 100 {
		t.Fatalf("after new rows the Global Shard has the files %v, want one file of the Row IDs from 101", ps)
	}
}

// runUntil runs the steps of the Columnar Store, as run does, until done
// holds. A step can wait for the pace of the steps before it past the end of
// one run, so it runs again, each time after the interval between two
// passes.
func (c *colNode) runUntil(done func() bool) {
	c.t.Helper()
	for range 20 {
		c.run()
		if done() {
			return
		}
	}
	c.t.Fatal("the steps of the Columnar Store did not reach the state that the test waits for")
}

// rewriteAfterCheckpoint changes rows of the file of the tenant tn on the
// shard sh, makes a checkpoint, and runs the steps until a rewrite replaced
// the file, with the free space avail on the disk. It returns a function
// that reports whether the old file is on the disk. The
// maintenance tasks wait until the test read the file to rewrite: in the
// free mode of the executor, a pass of the Columnar Store would rewrite it
// before.
func (c *colNode) rewriteAfterCheckpoint(tn tenant.Key, sh *shardUnit, avail uint64) func() bool {
	c.t.Helper()
	c.n.o.Executor.Pause(background.Maintenance)
	c.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 30")
	c.n.checkpointNow(c.t)
	old := parts(sh)[0].Hash
	c.disk.avail.Store(avail)
	if err := c.n.RefreshDiskSpace(); err != nil {
		c.t.Fatal(err)
	}
	c.n.o.Executor.Resume(background.Maintenance)
	c.runUntil(func() bool {
		ps := parts(sh)
		return len(ps) == 1 && ps[0].Hash != old
	})
	name := filepath.Join(ShardDir("data", sh.id), "columnar", fmt.Sprintf("%x.cpart", old))
	return func() bool {
		_, err := c.disk.Stat(name)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			c.t.Fatal(err)
		}
		return err == nil
	}
}

// TestARewriteLetsGoOfItsOldFileWithNoNewEntry rewrites a file after a
// checkpoint, and then applies no entry. The old file stays on the disk
// until a flush makes the rewrite durable, and the checkpoint task
// flushes it, though the shard applied no entry since the last checkpoint.
func TestARewriteLetsGoOfItsOldFileWithNoNewEntry(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 100)
	c.run()
	committed := sh.log.CommittedLSN()
	exists := c.rewriteAfterCheckpoint(tn, sh, 1<<40)
	if !exists() || !sh.machine.Unflushed() {
		t.Fatal("the old file is gone before a flush made the rewrite durable")
	}
	// Stop periodic statement_stats flushes for the setup SQL so no entry
	// commits on the shard after the rewrite.
	if err := c.n.stats.CloseShard(sh.id); err != nil {
		t.Fatal(err)
	}
	if _, err := c.vc.Advance(checkpointTime); err != nil {
		t.Fatal(err)
	}
	c.n.o.Executor.RunUntilQuiet()
	if exists() || sh.machine.Unflushed() {
		t.Error("the old file stays after the checkpoint task, with no entry after the rewrite")
	}
	if got := sh.log.CommittedLSN(); got != committed+1 {
		t.Errorf("the shard committed up to LSN %d, want only the update after LSN %d", got, committed)
	}
}

// TestARewriteOnAFullDiskLetsGoOfItsOldFileAtOnce rewrites a file while the
// disk is full, and applies no entry: the install makes the checkpoint at
// once, so the old file leaves the disk with no wait for the checkpoint task.
func TestARewriteOnAFullDiskLetsGoOfItsOldFileAtOnce(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 100)
	c.run()
	exists := c.rewriteAfterCheckpoint(tn, sh, uint64(c.n.diskMon.StopBytes())-1)
	if exists() || sh.machine.Unflushed() {
		t.Error("the old file stays after a rewrite on a full disk, with no entry after the rewrite")
	}
}

// TestUnchangedUpdateDoesNotMarkSealedPart seals a file, runs an UPDATE that
// changes no stored value, verifies the file stays unmarked, and confirms a
// subsequent changing UPDATE marks those rows.
func TestUnchangedUpdateDoesNotMarkSealedPart(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 100)
	c.run()
	if got := parts(sh)[0].Meta.GetMarkedRows(); got != 0 {
		t.Fatalf("after seal the file has %d marked rows, want 0", got)
	}
	c.exec(tn, "UPDATE facts SET v = v WHERE id < 25")
	if got := parts(sh)[0].Meta.GetMarkedRows(); got != 0 {
		t.Fatalf("after no-op UPDATE the file has %d marked rows, want 0", got)
	}
	c.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 25")
	if got := parts(sh)[0].Meta.GetMarkedRows(); got != 25 {
		t.Fatalf("after changing UPDATE the file has %d marked rows, want 25", got)
	}
}

// TestColbuildHoldsRewriteAndRetriesOnLowRoom verifies that when free disk
// space is below SizeBytes + FrameOverheadBytes, colbuild holds the rewrite
// and retries after storagefixed.RoomRetryInterval.
func TestColbuildHoldsRewriteAndRetriesOnLowRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := openColNode(t)
		c.vc.Freeze()
		tns, shards := c.tenants(2, true)
		sh := shards[0]
		c.insert(tns[0], 0, 40)
		c.insert(tns[1], 100, 140)
		c.run()
		ps := parts(sh)
		if len(ps) != 1 {
			t.Fatalf("expected 1 sealed part, got %d", len(ps))
		}
		origHash := ps[0].Hash
		need := ps[0].Meta.GetSizeBytes() + uint64(columnar.FrameOverheadBytes)

		c.n.o.Executor.Pause(background.Maintenance)
		c.exec(tns[0], "PURGE TENANT")
		c.n.checkpointNow(c.t)
		stop := uint64(c.n.diskMon.StopBytes())
		c.disk.avail.Store(need - 1)
		if err := c.n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		c.n.o.Executor.Resume(background.Maintenance)

		if _, err := c.vc.Advance(colbuild.PassInterval); err != nil {
			t.Fatal(err)
		}
		c.n.columnar.Wake()
		counts := c.n.o.Executor.RunUntilQuiet()
		if counts["columnar steps"] == 0 {
			t.Fatal("columnar steps did not run")
		}
		if cur := parts(sh); len(cur) != 1 || cur[0].Hash != origHash {
			t.Fatalf("rewrite ran with free space %d < %d", need-1, need)
		}

		// Just before RoomRetryInterval, colbuild stays asleep.
		if _, err := c.vc.Advance(storagefixed.RoomRetryInterval - time.Millisecond); err != nil {
			t.Fatal(err)
		}
		counts = c.n.o.Executor.RunUntilQuiet()
		if counts["columnar steps"] != 0 {
			t.Fatalf("columnar steps ran before RoomRetryInterval: %v", counts)
		}

		// Provide room (still DISK_FULL) and reach RoomRetryInterval: rewrite now succeeds.
		c.disk.avail.Store(max(need, stop/2))
		if err := c.n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		if _, err := c.vc.Advance(time.Millisecond); err != nil {
			t.Fatal(err)
		}
		counts = c.n.o.Executor.RunUntilQuiet()
		if counts["columnar steps"] == 0 {
			t.Fatal("columnar steps did not wake at RoomRetryInterval")
		}
		if cur := parts(sh); len(cur) != 1 || cur[0].Hash == origHash {
			t.Fatalf("rewrite did not proceed once free space reached %d", max(need, stop/2))
		}
	})
}

// TestInstallSnapshotStampsUptimeAndWakesColbuild proves that InstallSnapshot
// keeps an idle colbuild quiet for clean parts, stamps uptime and wakes
// colbuild for dirty or deleted parts, and wakes diskMon on success.
func TestInstallSnapshotStampsUptimeAndWakesColbuild(t *testing.T) {
	t.Run("clean_stays_quiet", func(t *testing.T) {
		src, dst := openColNode(t), openColNode(t)
		tns, shards := dst.tenants(1, true)
		tn, id := tns[0], shards[0].id
		src.insert(tn, 0, 100)
		src.run()
		snap, err := shardApplier{n: src.n, sh: src.n.byID[id]}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()
		dst.n.o.Executor.RunUntilQuiet()
		if err := (shardApplier{n: dst.n, sh: dst.n.byID[id]}).InstallSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if got := dst.n.uptime.Cparts(); len(got) != 0 {
			t.Fatalf("clean InstallSnapshot stamped uptime entries: %+v", got)
		}
		counts := dst.n.o.Executor.RunUntilQuiet()
		if counts["columnar steps"] != 0 {
			t.Fatalf("clean InstallSnapshot woke colbuild: %v", counts)
		}
		if counts["disk space monitor"] == 0 {
			t.Fatalf("InstallSnapshot did not wake diskMon: %v", counts)
		}
	})

	t.Run("dirty_stamps_and_wakes", func(t *testing.T) {
		src, dst := openColNode(t), openColNode(t)
		tns, shards := dst.tenants(1, true)
		tn, id := tns[0], shards[0].id
		src.insert(tn, 0, 100)
		src.run()
		src.n.o.Executor.Pause(background.Maintenance)
		src.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 5")
		src.n.o.Executor.Resume(background.Maintenance)
		dirty := parts(src.n.byID[id])
		if len(dirty) != 1 || dirty[0].Meta.GetMarkedRows() != 5 {
			t.Fatalf("expected 1 dirty part with 5 marked rows, got %+v", dirty)
		}
		snap, err := shardApplier{n: src.n, sh: src.n.byID[id]}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()
		dst.n.o.Executor.RunUntilQuiet()
		if err := (shardApplier{n: dst.n, sh: dst.n.byID[id]}).InstallSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		st, ok := dst.n.uptime.Cpart(id, uptime.PartDigest(dirty[0].Hash))
		if !ok || st.DeletedAt.IsSome() {
			t.Fatalf("dirty InstallSnapshot uptime stamp = (%+v, %v), want MarkedAt only", st, ok)
		}
		counts := dst.n.o.Executor.RunUntilQuiet()
		if counts["columnar steps"] == 0 {
			t.Fatalf("dirty InstallSnapshot did not wake idle colbuild: %v", counts)
		}
		if counts["disk space monitor"] == 0 {
			t.Fatalf("InstallSnapshot did not wake diskMon: %v", counts)
		}
	})

	t.Run("deleted_stamps_and_wakes", func(t *testing.T) {
		src, dst := openColNode(t), openColNode(t)
		tns, shards := dst.tenants(2, true)
		id := shards[0].id
		src.insert(tns[0], 0, 40)
		src.insert(tns[1], 100, 140)
		src.run()
		src.n.o.Executor.Pause(background.Maintenance)
		src.exec(tns[0], "PURGE TENANT")
		src.n.o.Executor.Resume(background.Maintenance)
		delParts := parts(src.n.byID[id])
		if len(delParts) != 1 || delParts[0].Meta.GetOldestDeletedAtMicros() == 0 {
			t.Fatalf("expected 1 deleted part, got %+v", delParts)
		}
		snap, err := shardApplier{n: src.n, sh: src.n.byID[id]}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = snap.Close() }()
		dst.n.o.Executor.RunUntilQuiet()
		if err := (shardApplier{n: dst.n, sh: dst.n.byID[id]}).InstallSnapshot(snap); err != nil {
			t.Fatal(err)
		}
		st, ok := dst.n.uptime.Cpart(id, uptime.PartDigest(delParts[0].Hash))
		if !ok || !st.DeletedAt.IsSome() {
			t.Fatalf("deleted InstallSnapshot uptime stamp = (%+v, %v), want DeletedAt set", st, ok)
		}
		counts := dst.n.o.Executor.RunUntilQuiet()
		if counts["columnar steps"] == 0 {
			t.Fatalf("deleted InstallSnapshot did not wake idle colbuild: %v", counts)
		}
		if counts["disk space monitor"] == 0 {
			t.Fatalf("InstallSnapshot did not wake diskMon: %v", counts)
		}
	})
}

// syncCatalog brings the catalog of each Data Shard to the version of the
// meta catalog.
func (c *colNode) syncCatalog() error {
	ver, err := c.n.router.MetaCatalogVersion(c.t.Context())
	if err != nil {
		return err
	}
	return c.n.syncer.SyncAllTo(c.t.Context(), ver)
}

// TestDirtyAndDeletedMarksStampUptimeSynchronouslyAndAcrossRestart verifies
// that dirty and deleted .cpart uptime stamps are recorded at apply time and
// at startup (for every Data Shard) before any colbuild maintenance pass runs,
// so delaying colbuild past MarkRewriteAge still rewrites immediately once it
// reaches the shard.
func TestDirtyAndDeletedMarksStampUptimeSynchronouslyAndAcrossRestart(t *testing.T) {
	h, _, codes := testHalter()
	fsys := vfs.NewMem()
	vc := clock.NewVirtual(clock.Real{})
	vc.Freeze()

	open := func(pauseMaint bool) (*Node, *queryprocessor.Processor) {
		ex := background.New(background.Options{Clock: vc, Stepped: true})
		if pauseMaint {
			ex.Pause(background.Maintenance)
		}
		n, err := Open(Options{FS: fsys, Dir: "data", Clock: vc, Executor: ex, Stop: h.Stop})
		if err != nil {
			_ = ex.Close()
			t.Fatal(err)
		}
		n.columnar.SetSealRows(64)
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			_ = ex.Close()
			t.Fatal(err)
		}
		return n, p
	}
	closeNode := func(n *Node, checkpoint bool) {
		ex := n.o.Executor
		if err := n.Close(context.Background(), checkpoint); err != nil {
			t.Fatal(err)
		}
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}

	n, p := open(false)
	c := &colNode{t: t, n: n, p: p, vc: vc, codes: codes, sealRows: 64}
	c.ddl("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE facts (tn tk_string, id INT64, v INT64, s STRING, d DECIMAL(10, 2), ts TIMESTAMP, b Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)")

	// Pick two tenants on one shard (mixed .cpart for PURGE TENANT) and a
	// third tenant on a different shard (dirty single-row UPDATE).
	same, sameShards := c.tenants(2, true)
	shDel := sameShards[0].id
	var tnDirty tenant.Key
	var shDirty ids.ShardID
	typeID := same[0].TypeID()
	sm := shardmap.Default()
	for i := range 1000 {
		raw := fmt.Sprintf("other-%03d", i)
		sid := sm.ShardForTenant(typeID, raw)
		if sid == shDel {
			continue
		}
		tn, err := tenant.Parse(typeID, raw, "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		tnDirty, shDirty = tn, sid
		break
	}
	if shDirty == "" {
		t.Fatal("failed to find a second shard distinct from shDel")
	}

	c.insert(same[0], 0, 40)
	c.insert(same[1], 100, 140)
	c.run()
	c.insert(tnDirty, 0, 80)
	c.run()

	dirtyBefore := parts(n.byID[shDirty])
	delBefore := parts(n.byID[shDel])
	if len(dirtyBefore) != 1 || len(delBefore) != 1 {
		t.Fatalf("expected 1 part on each shard, got dirty=%d del=%d", len(dirtyBefore), len(delBefore))
	}
	dirtyHash := dirtyBefore[0].Hash
	delHash := delBefore[0].Hash

	// Pause Maintenance so colbuild cannot run a pass while we apply marks and
	// deletions, and advance uptime so stamped values are non-zero.
	if _, err := vc.Advance(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	stampAt := n.uptime.Now()
	n.o.Executor.Pause(background.Maintenance)
	c.exec(tnDirty, "UPDATE facts SET v = 999 WHERE id = 5")
	c.exec(same[0], "PURGE TENANT")

	// Wait for apply only (Maintenance stays paused).
	if err := n.applyCommitted(); err != nil {
		t.Fatal(err)
	}
	stDirty, ok := n.uptime.Cpart(shDirty, uptime.PartDigest(dirtyHash))
	if !ok || stDirty.MarkedAt != stampAt || stDirty.DeletedAt.IsSome() {
		t.Fatalf("dirty stamp immediately after apply = (%+v, %v), want MarkedAt=%v without DeletedAt", stDirty, ok, stampAt)
	}
	stDel, ok := n.uptime.Cpart(shDel, uptime.PartDigest(delHash))
	delAt, hasDel := stDel.DeletedAt.Get()
	if !ok || !hasDel || delAt != stampAt {
		t.Fatalf("deleted stamp immediately after apply = (%+v, %v), want DeletedAt=%v", stDel, ok, stampAt)
	}
	closeNode(n, true)

	// Remove persisted uptime to simulate restart with unstamped dirty/deleted
	// parts across multiple shards, and reopen with Maintenance still paused.
	if err := fsys.Remove(filepath.Join("data", uptime.FileName)); err != nil {
		t.Fatal(err)
	}
	n2, _ := open(true)
	if st, ok := n2.uptime.Cpart(shDirty, uptime.PartDigest(dirtyHash)); !ok || st.MarkedAt != 0 || st.DeletedAt.IsSome() {
		closeNode(n2, true)
		t.Fatalf("startup dirty stamp with Maintenance paused = (%+v, %v), want MarkedAt=0 without DeletedAt", st, ok)
	}
	if st, ok := n2.uptime.Cpart(shDel, uptime.PartDigest(delHash)); !ok || !st.DeletedAt.IsSome() {
		closeNode(n2, true)
		t.Fatalf("startup deleted stamp with Maintenance paused = (%+v, %v), want DeletedAt set", st, ok)
	}
	closeNode(n2, true)

	// Reopen with Maintenance active and no manual Wake call: startup must
	// wake colbuild automatically and rewrite the dirty part once
	// MarkRewriteAge has elapsed.
	if err := fsys.Remove(filepath.Join("data", uptime.FileName)); err != nil {
		t.Fatal(err)
	}
	n3, _ := open(false)
	defer func() { closeNode(n3, true) }()

	// Advance clock past MarkRewriteAge before Maintenance runs (matching
	// colbuild waiting behind KV Pool turns across a 72h jump).
	if _, err := vc.Advance(colbuild.MarkRewriteAge); err != nil {
		t.Fatal(err)
	}
	counts := n3.o.Executor.RunUntilQuiet()
	if counts["columnar steps"] == 0 {
		t.Fatalf("startup did not wake columnar steps for dirty/deleted parts: %v", counts)
	}

	dirtyAfter := parts(n3.byID[shDirty])
	if len(dirtyAfter) != 1 || dirtyAfter[0].Hash == dirtyHash || dirtyAfter[0].Meta.GetMarkedRows() != 0 {
		t.Fatalf("dirty part did not rewrite immediately once startup woke colbuild after 72h: %+v (old=%x)", dirtyAfter, dirtyHash)
	}
	if len(*codes) != 0 {
		t.Errorf("the process stopped with the exit codes %v", *codes)
	}
}

// TestColbuildSealInstallStampsDirtyPart verifies that when a seal installs a
// new .cpart file that already has a mark from an UPDATE applied after its
// build View, colbuild stamps the installed part before Work returns.
func TestColbuildSealInstallStampsDirtyPart(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 80)

	c.n.o.Executor.Pause(background.Maintenance)
	c.vc.Freeze()
	if _, err := c.vc.Advance(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	wantAt := c.n.uptime.Now()

	var hookRan bool
	var hookErr error
	c.n.columnar.SetAfterBuildHook(func(id ids.ShardID) {
		if id != sh.id || hookRan {
			return
		}
		hookRan = true
		if err := execOn(c.t.Context(), c.p, tn, "UPDATE facts SET v = 999 WHERE id = 5"); err != nil {
			hookErr = err
			return
		}
		hookErr = c.n.applyCommitted()
	})
	t.Cleanup(func() { c.n.columnar.SetAfterBuildHook(nil) })

	_, did, err := c.n.columnar.Work(c.t.Context(), sh.id)
	if err != nil {
		t.Fatalf("Work: %v", err)
	}
	if !did {
		t.Fatal("Work did not run the seal")
	}
	if !hookRan || hookErr != nil {
		t.Fatalf("afterBuild hook ran=%v err=%v", hookRan, hookErr)
	}
	ps := parts(sh)
	if len(ps) != 1 || ps[0].Meta.GetMarkedRows() != 1 {
		t.Fatalf("sealed parts = %+v, want 1 part with 1 marked row", ps)
	}
	st, ok := c.n.uptime.Cpart(sh.id, uptime.PartDigest(ps[0].Hash))
	if !ok || st.MarkedAt != wantAt || st.DeletedAt.IsSome() {
		t.Fatalf("stamp after dirty seal install = (%+v, %v), want MarkedAt=%v without DeletedAt", st, ok, wantAt)
	}
}

// TestColbuildSameHashRewriteStampsDirtyPart verifies that when a rewrite
// writes the same bytes (so new hash == old hash) and an UPDATE marks a row
// after its build View, DeleteCpart(retiredHash) does not leave the new part
// unstamped after Work returns.
func TestColbuildSameHashRewriteStampsDirtyPart(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 80)
	c.run()
	before := parts(sh)
	if len(before) != 1 {
		t.Fatalf("expected 1 sealed part, got %d", len(before))
	}
	oldHash := before[0].Hash

	c.n.o.Executor.Pause(background.Maintenance)
	c.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 30")
	c.exec(tn, "UPDATE facts SET v = v - 1 WHERE id < 30")
	if err := c.n.applyCommitted(); err != nil {
		t.Fatal(err)
	}
	c.vc.Freeze()
	if _, err := c.vc.Advance(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	wantAt := c.n.uptime.Now()

	var hookRan bool
	var hookErr error
	c.n.columnar.SetAfterBuildHook(func(id ids.ShardID) {
		if id != sh.id || hookRan {
			return
		}
		hookRan = true
		if err := execOn(c.t.Context(), c.p, tn, "UPDATE facts SET v = v + 100 WHERE id = 5"); err != nil {
			hookErr = err
			return
		}
		hookErr = c.n.applyCommitted()
	})
	t.Cleanup(func() { c.n.columnar.SetAfterBuildHook(nil) })

	_, did, err := c.n.columnar.Work(c.t.Context(), sh.id)
	if err != nil {
		t.Fatalf("Work: %v", err)
	}
	if !did {
		t.Fatal("Work did not run the rewrite")
	}
	if !hookRan || hookErr != nil {
		t.Fatalf("afterBuild hook ran=%v err=%v", hookRan, hookErr)
	}
	ps := parts(sh)
	if len(ps) != 1 || ps[0].Hash != oldHash || ps[0].Meta.GetMarkedRows() != 1 {
		t.Fatalf("rewritten parts = %+v, want 1 part with hash=%x and 1 marked row", ps, oldHash)
	}
	st, ok := c.n.uptime.Cpart(sh.id, uptime.PartDigest(ps[0].Hash))
	if !ok || st.MarkedAt != wantAt || st.DeletedAt.IsSome() {
		t.Fatalf("stamp after same-hash dirty rewrite = (%+v, %v), want MarkedAt=%v without DeletedAt", st, ok, wantAt)
	}
}

type wallOffsetClock struct {
	base *clock.Virtual
	wall atomic.Int64
}

func (c *wallOffsetClock) WallNow() clock.Wall {
	return c.base.WallNow().Add(time.Duration(c.wall.Load()))
}
func (c *wallOffsetClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func TestColumnarDeletedDataAgeIgnoresWallClockCorrection(t *testing.T) {
	h, _, codes := testHalter()
	disk := newLimitedDisk(1 << 40)
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	vc := clock.NewVirtual(clock.Real{})
	clk := &wallOffsetClock{base: vc}
	n, err := Open(withExecutor(t, Options{FS: disk, Dir: "data", Clock: clk, Stop: h.Stop, Metrics: reg}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	n.columnar.SetSealRows(64)
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	c := &colNode{t: t, n: n, p: p, vc: vc, disk: disk, reg: reg, codes: codes, sealRows: 64}
	t.Cleanup(func() {
		disk.avail.Store(1 << 40)
		if cerr := n.Close(context.Background(), true); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("the process stopped with the exit codes %v", *codes)
		}
	})
	c.createFacts()
	tns, _ := c.tenants(2, true)
	c.insert(tns[0], 0, 40)
	c.insert(tns[1], 100, 140)
	c.run()

	// Wall clock ran ahead by 2 hours when PURGE TENANT commits, then is corrected back.
	c.n.o.Executor.Pause(background.Maintenance)
	clk.wall.Store(int64(2 * time.Hour))
	c.exec(tns[0], "PURGE TENANT")
	if got := c.metric("osmia_columnar_deleted_data_parts"); got != "osmia_columnar_deleted_data_parts 1" {
		t.Fatalf("after purge /metrics has %q, want 1 deleted part", got)
	}
	clk.wall.Store(0)
	if _, err := vc.Advance(time.Minute); err != nil {
		t.Fatal(err)
	}
	line := c.metric("osmia_columnar_deleted_data_oldest_age_seconds")
	var age float64
	if _, err := fmt.Sscanf(line, "osmia_columnar_deleted_data_oldest_age_seconds %f", &age); err != nil {
		t.Fatalf("parse %q: %v", line, err)
	}
	if age < 60 || age > 70 {
		t.Fatalf("%q after correcting +2h wall clock back and advancing M 1m, want age in [60, 70]", line)
	}
	c.n.o.Executor.Resume(background.Maintenance)
}

func TestColumnarDeletedAgePrunesRetiredParts(t *testing.T) {
	c := openColNodeWith(t, nil, 64)
	c.vc.Freeze()
	c.createFacts()
	c.ddl("CREATE TABLE facts2 (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	tns, shards := c.tenants(6, true)
	sh := shards[0]
	c.insert(tns[0], 0, 40)
	c.insert(tns[1], 100, 140)
	c.run()
	var v2a, v2b []string
	for i := range 40 {
		v2a = append(v2a, fmt.Sprintf("(%d, %d)", i, i))
		v2b = append(v2b, fmt.Sprintf("(%d, %d)", 100+i, i))
	}
	c.exec(tns[2], "INSERT INTO facts2 (id, v) VALUES "+strings.Join(v2a, ", "))
	c.exec(tns[3], "INSERT INTO facts2 (id, v) VALUES "+strings.Join(v2b, ", "))
	c.run()
	c.insert(tns[4], 200, 280)
	c.run()
	c.insert(tns[5], 300, 380)
	c.run()

	// Pause Maintenance so colbuild does not rewrite dirty or deleted parts.
	c.n.o.Executor.Pause(background.Maintenance)
	defer c.n.o.Executor.Resume(background.Maintenance)

	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	factsID := ids.ObjectID(c.tableIDOf(v, "facts"))
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	var factsMixedHash [sha256.Size]byte
	for _, p := range parts(sh) {
		if p.TableID == factsID && !p.Meta.GetSingleTenant() {
			factsMixedHash = p.Hash
		}
	}
	if factsMixedHash == ([sha256.Size]byte{}) {
		t.Fatalf("missing mixed part for facts in %+v", parts(sh))
	}

	// Purge tns[0] -> marks facts's mixed part as deleted at U0.
	c.exec(tns[0], "PURGE TENANT")
	// Mark single-tenant parts for tns[4] (to TRUNCATE) and tns[5] (to PURGE TENANT).
	c.exec(tns[4], "UPDATE facts SET v = v + 1 WHERE id = 200")
	c.exec(tns[5], "UPDATE facts SET v = v + 1 WHERE id = 300")
	// A commit returns before the apply of its entry stamps or drops parts,
	// so each check waits for the applies.
	<-sh.run.caughtUp()
	if got := c.metric("osmia_columnar_deleted_data_parts"); got != "osmia_columnar_deleted_data_parts 1" {
		t.Fatalf("after first purge: %q, want 1", got)
	}
	singleHashes := map[[sha256.Size]byte]struct{}{}
	for _, e := range c.n.uptime.Cparts() {
		if e.Key.Shard == sh.id && uptime.PartDigest(factsMixedHash) != e.Key.Digest {
			singleHashes[e.Key.Digest] = struct{}{}
		}
	}
	if len(singleHashes) != 2 {
		t.Fatalf("expected 2 stamped single-tenant dirty parts, got %d (%+v)", len(singleHashes), c.n.uptime.Cparts())
	}

	// Advance M by 2 hours, then purge tns[2] -> marks facts2's mixed part as deleted at U0+2h.
	if _, err := c.vc.Advance(2 * time.Hour); err != nil {
		t.Fatal(err)
	}
	c.exec(tns[2], "PURGE TENANT")
	<-sh.run.caughtUp()
	if got := c.metric("osmia_columnar_deleted_data_parts"); got != "osmia_columnar_deleted_data_parts 2" {
		t.Fatalf("after second purge: %q, want 2", got)
	}

	// TRUNCATE TABLE and single-tenant PURGE TENANT prune their retired stamps immediately.
	c.exec(tns[4], "TRUNCATE TABLE facts")
	c.exec(tns[5], "PURGE TENANT")
	<-sh.run.caughtUp()
	for h := range singleHashes {
		if st, ok := c.n.uptime.Cpart(sh.id, uptime.PartDigest(h)); ok {
			t.Fatalf("retired single-tenant part %x kept uptime stamp %+v", h, st)
		}
	}

	// DROP TABLE facts retires facts's older deleted part; only facts2's part (age 0 s) remains.
	c.ddl("DROP TABLE facts")
	ver, err := c.n.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.n.syncer.SyncAllTo(t.Context(), ver); err != nil {
		t.Fatal(err)
	}
	// The catalog version is visible before the apply drops the stamps.
	<-sh.run.caughtUp()
	if st, ok := c.n.uptime.Cpart(sh.id, uptime.PartDigest(factsMixedHash)); ok {
		t.Fatalf("dropped facts part %x kept uptime stamp %+v", factsMixedHash, st)
	}
	if got := c.metric("osmia_columnar_deleted_data_parts"); got != "osmia_columnar_deleted_data_parts 1" {
		t.Fatalf("after DROP TABLE facts: %q, want 1", got)
	}
	line := c.metric("osmia_columnar_deleted_data_oldest_age_seconds")
	var age float64
	if _, err := fmt.Sscanf(line, "osmia_columnar_deleted_data_oldest_age_seconds %f", &age); err != nil {
		t.Fatalf("parse %q: %v", line, err)
	}
	if age > 10 {
		t.Fatalf("after DROP TABLE facts, %q reflects dropped part instead of live facts2 part (age 0s)", line)
	}
}
