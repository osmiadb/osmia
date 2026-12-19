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
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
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
	t     *testing.T
	n     *Node
	p     *queryprocessor.Processor
	vc    *clock.Virtual
	disk  *limitedDisk
	reg   *metrics.Registry
	codes *[]int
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
	n.columnar.sealRows = sealRows
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	c := &colNode{t: t, n: n, p: p, vc: vc, disk: disk, reg: reg, codes: codes}
	t.Cleanup(func() {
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
	if _, err := vc.Advance(columnarPassInterval); err != nil {
		t.Fatal(err)
	}
	n.columnar.task.Wake()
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
		sid := sm.ShardForTenant(ids.TenantTypeID(typeID), raw)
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
					out = append(out, cpartRow{rowID: b.RowIDs[i], v: b.Cols[0].Int64s[i], s: string(b.Cols[1].Strings.At(i))})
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
	s, err := n.columnarMetrics()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// checkpointNow makes a checkpoint of each shard of n.
func (n *Node) checkpointNow(t *testing.T) {
	t.Helper()
	if err := n.checkpoint(); err != nil {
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
	c.disk.avail.Store(sealRoomBytes - 1)
	c.run()
	if ps := parts(sh); len(ps) != 0 {
		t.Fatalf("with a full disk the shard has the files %v, want none", ps)
	}
	c.disk.avail.Store(sealRoomBytes)
	c.run()
	if ps := parts(sh); len(ps) != 1 {
		t.Fatalf("with free space the shard has the files %v, want one", ps)
	}
	before := c.n.columnarMustStats(t).SizeBytes
	c.exec(tns[0], "PURGE TENANT")
	c.insert(tns[1], 140, 240)
	c.disk.avail.Store(sealRoomBytes - 1)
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
	if _, err := c.vc.Advance(markRewriteAge); err != nil {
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
		n.columnar.sealRows = 64
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return n, p
	}
	n, p := open()
	c := &colNode{t: t, n: n, p: p, vc: vc, codes: codes}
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
	if cerr := v.Close(); err == nil {
		err = cerr
	}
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

// TestAMarkThatComesDueDuringAPassKeepsTheTaskAwake ends a pass with a mark
// that came due during it, after the step that read it: the task has work
// again, and does not wait for the next apply.
func TestAMarkThatComesDueDuringAPassKeepsTheTaskAwake(t *testing.T) {
	c := openColNode(t)
	c.run()
	cs := &c.n.columnar
	cs.inPass, cs.busy, cs.shard = true, false, len(c.n.dataShards)-1
	cs.armed.Store(false)
	cs.due = c.vc.Now()
	next, err := c.n.columnarStep(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if cs.inPass || !next.More {
		t.Fatalf("after a pass with a due mark the step returned %+v (in a pass: %v), want more work", next, cs.inPass)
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
// until a flush makes the rewrite durable, and the checkpoint by time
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
	if _, err := c.vc.Advance(checkpointTime); err != nil {
		t.Fatal(err)
	}
	c.n.o.Executor.RunUntilQuiet()
	if exists() || sh.machine.Unflushed() {
		t.Error("the old file stays after the checkpoint by time, with no entry after the rewrite")
	}
	if got := sh.log.CommittedLSN(); got != committed+1 {
		t.Errorf("the shard committed up to LSN %d, want only the update after LSN %d", got, committed)
	}
}

// TestARewriteOnAFullDiskLetsGoOfItsOldFileAtOnce rewrites a file while the
// disk is full, and applies no entry: the install makes the checkpoint at
// once, so the old file leaves the disk with no wait for the checkpoint by
// time.
func TestARewriteOnAFullDiskLetsGoOfItsOldFileAtOnce(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 100)
	c.run()
	exists := c.rewriteAfterCheckpoint(tn, sh, sealRoomBytes-1)
	if exists() || sh.machine.Unflushed() {
		t.Error("the old file stays after a rewrite on a full disk, with no entry after the rewrite")
	}
}

// TestASnapshotInstallsWhileAStepBuilds holds a seal of a shard after it
// built its files, with its View open, and installs a snapshot of another
// node into the shard meanwhile: the install waits for the turn of the
// Columnar Store of the shard, the seal installs nothing, as the snapshot
// came after its View, and then the install ends.
func TestASnapshotInstallsWhileAStepBuilds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, dst := openColNode(t), openColNode(t)
		tns, shards := dst.tenants(1, true)
		tn, id := tns[0], shards[0].id
		src.insert(tn, 0, 30)
		src.insert(tn, 30, 60)
		src.insert(tn, 60, 90)
		dst.insert(tn, 0, 100)
		snap, err := shardApplier{n: src.n, sh: src.n.byID[id]}.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := snap.Close(); err != nil {
				t.Error(err)
			}
		}()
		sh := dst.n.byID[id]
		if snap.LSN() <= sh.machine.AppliedLSN() {
			t.Fatalf("the snapshot is at LSN %d, and the shard applied up to LSN %d", snap.LSN(), sh.machine.AppliedLSN())
		}
		built, proceed := make(chan struct{}), make(chan struct{})
		hook := func(*shardUnit) {
			close(built)
			<-proceed
		}
		dst.n.afterBuild.Store(&hook)
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				if _, err := dst.vc.Advance(columnarPassInterval); err != nil {
					return err
				}
				dst.n.columnar.task.Wake()
				dst.n.o.Executor.RunUntilQuiet()
				return nil
			}
			<-built
			return shardApplier{n: dst.n, sh: sh}.InstallSnapshot(snap)
		})
		// The seal waits with its View open, and the install waits for the
		// turn.
		synctest.Wait()
		close(proceed)
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		dst.n.afterBuild.Store(nil)
		if got := sh.machine.AppliedLSN(); got != snap.LSN() {
			t.Fatalf("after the install the shard is at LSN %d, want %d", got, snap.LSN())
		}
		if ps := parts(sh); len(ps) != 0 {
			t.Fatalf("after the install the shard has the files %v of a seal of the state before it", ps)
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

// beforeViewOnce makes the first step of the Columnar Store on the shard sh
// that chose its work run fn before it opens the View of its build. The
// channel that it returns gets the error of fn once fn ran.
func (c *colNode) beforeViewOnce(sh *shardUnit, fn func() error) chan error {
	done := make(chan error, 1)
	var ran atomic.Bool
	hook := func(at *shardUnit) {
		if at == sh && ran.CompareAndSwap(false, true) {
			done <- fn()
		}
	}
	c.n.beforeView.Store(&hook)
	c.t.Cleanup(func() { c.n.beforeView.Store(nil) })
	return done
}

// ranHook fails the test when the hook of done did not run, or failed.
func (c *colNode) ranHook(done chan error) {
	c.t.Helper()
	if len(done) == 0 {
		c.t.Fatal("no step of the Columnar Store ran the hook")
	}
	if err := <-done; err != nil {
		c.t.Fatal(err)
	}
}

// TestARewriteAfterADropTableIsStale drops a table after a step chose to
// rewrite a file of it, before the step opens its View: the rewrite is
// stale and does nothing, and the node does not stop.
func TestARewriteAfterADropTableIsStale(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	c.insert(tn, 0, 100)
	c.run()
	if ps := parts(sh); len(ps) != 1 {
		t.Fatalf("the shard has the files %v, want one", ps)
	}
	done := c.beforeViewOnce(sh, func() error {
		if err := ddlOn(c.t.Context(), c.p, "DROP TABLE facts"); err != nil {
			return err
		}
		return c.syncCatalog()
	})
	c.exec(tn, "UPDATE facts SET v = v + 1 WHERE id < 30")
	c.run()
	c.ranHook(done)
	if ps := parts(sh); len(ps) != 0 {
		t.Fatalf("after the drop the shard has the files %v, want none", ps)
	}
}

// TestASealReadsTheTableFromItsOwnView adds a column to a table, and
// inserts a row with a value of it, after a step chose to seal the table
// and before the step opens its View: the seal reads the definition of the
// table from its View, copies the new row too, and the node does not stop.
func TestASealReadsTheTableFromItsOwnView(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	tn, sh := tns[0], shards[0]
	done := c.beforeViewOnce(sh, func() error {
		if err := ddlOn(c.t.Context(), c.p, "ALTER TABLE facts ADD COLUMN w Nullable(INT64)"); err != nil {
			return err
		}
		if err := c.syncCatalog(); err != nil {
			return err
		}
		return execOn(c.t.Context(), c.p, tn, "INSERT INTO facts (id, v, s, d, ts, w) VALUES (1000, 1, 'w', 1.25, TIMESTAMP '2026-01-01T00:00:00Z', 7)")
	})
	c.insert(tn, 0, 100)
	c.run()
	c.ranHook(done)
	ps := parts(sh)
	if len(ps) != 1 || ps[0].Meta.GetRowCount() != 101 {
		t.Fatalf("the shard has the files %v, want one file of the 101 rows", ps)
	}
	c.checkSummary("after the seal", sh)
}
