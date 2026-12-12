package node

import (
	"context"
	"encoding/binary"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// columnarTableID is the object ID of the table whose rows the tests put in
// the Columnar Stores, far above the IDs that the catalog of a new node
// gives.
const columnarTableID = 1 << 20

// columnarNode opens a node on a disk in memory with the clock c and the
// registry reg, and leads it.
func columnarNode(t *testing.T, c clock.Clock, reg *metrics.Registry) (*Node, vfs.FS) {
	t.Helper()
	h, _, codes := testHalter()
	fsys := vfs.NewMem()
	n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: c, Metrics: reg, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close the node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("the node stopped the process with the codes %v", *codes)
		}
	})
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("lead: %v", err)
	}
	return n, fsys
}

// createEventsTable commits the name and the descriptor of the table
// "events" with the ID columnarTableID on Meta, and syncs the catalog to the
// Data Shards, so that the metrics of the Columnar Stores name the table.
func createEventsTable(t *testing.T, n *Node) {
	t.Helper()
	tbl := catalog.NewTable(columnarTableID)
	at, err := tbl.AddColumn("at", types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{at}); err != nil {
		t.Fatal(err)
	}
	commitCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "events"), Value: mustEncode(catalog.EncodeNameTarget(tbl.Object()))},
		logentry.TablePut{Key: catalog.DescriptorKey(columnarTableID), Value: mustEncode(catalog.EncodeDescriptor(tbl))},
	})
}

// commitCatalog commits the catalog mutations on Meta, and syncs every Data
// Shard to the new catalog version.
func commitCatalog(t *testing.T, n *Node, muts []logentry.Mutation) {
	t.Helper()
	var writes []commitrequest.Range
	for _, m := range muts {
		switch m := m.(type) {
		case logentry.TablePut:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDelete:
			writes = append(writes, commitrequest.Point(m.Key))
		}
	}
	ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
		Snapshot: n.meta.log.CommittedLSN(), Writes: writes, Mutations: muts,
		Catalog: n.meta.catalogVersion(), ChangesCatalog: true,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the catalog = %+v, %v", ans, err)
	}
	n.metaAdj.Release(ans.LSN)
	if err := waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
		t.Fatalf("SyncAllTo: %v", err)
	}
}

// mustEncode returns b, and panics on err.
func mustEncode(b []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return b
}

// appendEvents commits an entry that appends one row for each time of times
// to the Columnar Store of Shard 0, and waits for its apply.
func appendEvents(t *testing.T, n *Node, times ...time.Time) {
	t.Helper()
	appendEventsTo(t, n.global, times...)
}

// appendEventsTo is appendEvents on the shard sh. No statement appends rows
// to the Columnar Store, so the entry carries the append as a mutation of
// its own. The first sequence number of the rows comes from the LSN of the
// last committed entry, so the numbers of the appends grow, and the rows of
// one append, at most 2^20, have numbers that follow each other.
func appendEventsTo(t *testing.T, sh *shardUnit, times ...time.Time) {
	t.Helper()
	a := logentry.ColumnarAppend{
		TableID: columnarTableID, TimeIndexColumnID: 1,
		FirstSeq: (uint64(sh.log.CommittedLSN()) + 1) << 20,
		Columns:  []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)}},
	}
	for _, at := range times {
		us := at.UnixMicro()
		a.PartitionDay = logentry.PartitionDayOf(us)
		a.Timestamps = append(a.Timestamps, us)
		payload := binary.AppendVarint(nil, us)
		row := binary.AppendUvarint(binary.AppendUvarint(nil, 1), uint64(len(payload))+1)
		a.Rows = append(a.Rows, append(row, payload...))
	}
	ans, err := sh.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:  sh.log.CommittedLSN(),
		Mutations: []logentry.Mutation{a},
		Catalog:   sh.catalogVersion(),
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the append = %+v, %v", ans, err)
	}
	sh.adj.Release(ans.LSN)
	if err := waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

// fixedClock is a clock that stays at one time, the base of a Virtual clock.
type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

// TestMetricsReportTheColumnarStore appends rows, makes a checkpoint, and
// reads /metrics: the parts, the bytes of the flush, and the rows and the
// size of the table under its names.
func TestMetricsReportTheColumnarStore(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := columnarNode(t, clock.Real{}, reg)
	createEventsTable(t, n)
	day := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	appendEvents(t, n, day, day.Add(time.Second), day.Add(2*time.Second))
	lines := scrapeMetricLines(t, reg)
	if got := lines["osmia_columnar_write_buffer_bytes"]; got == "osmia_columnar_write_buffer_bytes 0" || got == "" {
		t.Errorf("before the checkpoint, %q, want the memory of the rows", got)
	}
	if err := n.checkpoint(); err != nil {
		t.Fatal(err)
	}
	lines = scrapeMetricLines(t, reg)
	for name, want := range map[string]string{
		"osmia_columnar_parts":                                       "1",
		"osmia_columnar_max_parts_per_partition":                     "1",
		"osmia_columnar_write_buffer_bytes":                          "0",
		"osmia_columnar_deleted_data_parts":                          "0",
		"osmia_columnar_expired_parts_total":                         "0",
		`osmia_table_rows{schema_name="public",table_name="events"}`: "3",
	} {
		if got := lines[name]; got != name+" "+want {
			t.Errorf("%q, want %q", got, name+" "+want)
		}
	}
	size := n.global.machine.Columnar().Stats().Tables[columnarTableID].Bytes
	for _, name := range []string{
		`osmia_columnar_size_bytes{schema_name="public",table_name="events"}`,
		`osmia_table_size_bytes{schema_name="public",table_name="events"}`,
	} {
		if got, want := lines[name], name+" "+strconv.FormatInt(size, 10); got != want || size == 0 {
			t.Errorf("%q, want %q", got, want)
		}
	}
	flush := lines[`osmia_columnar_step_bytes_total{kind="flush"}`]
	if v, err := strconv.ParseFloat(strings.TrimPrefix(flush, `osmia_columnar_step_bytes_total{kind="flush"} `), 64); err != nil || v <= 0 {
		t.Errorf("%q, want the bytes of the flush", flush)
	}
	for _, name := range []string{"osmia_columnar_write_stall_seconds_total", "osmia_columnar_deleted_data_oldest_age_seconds", `osmia_columnar_step_bytes_total{kind="merge"}`, `osmia_columnar_step_bytes_total{kind="rewrite"}`} {
		if _, ok := lines[name]; !ok {
			t.Errorf("/metrics has no %s", name)
		}
	}
}

// commitMetaCatalog commits the catalog mutations on Meta alone, as a DDL
// does: the Data Shards keep the catalog before it until a sync.
func commitMetaCatalog(t *testing.T, n *Node, muts []logentry.Mutation) {
	t.Helper()
	var writes []commitrequest.Range
	for _, m := range muts {
		if p, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(p.Key))
		}
	}
	ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
		Snapshot: n.meta.log.CommittedLSN(), Writes: writes, Mutations: muts,
		Catalog: n.meta.catalogVersion(), ChangesCatalog: true,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the catalog = %+v, %v", ans, err)
	}
	n.metaAdj.Release(ans.LSN)
	if err := waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
}
