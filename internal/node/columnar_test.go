package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// columnarTableID is the object ID of the Append-Only table of the tests,
// far above the IDs that the catalog of a new node gives.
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

// createAppendOnlyTable commits the name and the descriptor of the
// Append-Only table "events" with no tenant column, a TIME INDEX, and a TTL
// of ttl, on Meta, and syncs the catalog to the Data Shards.
func createAppendOnlyTable(t *testing.T, n *Node, ttl time.Duration) {
	t.Helper()
	tbl := catalog.NewTable(columnarTableID)
	tbl.AppendOnly = true
	if _, err := tbl.AddColumn("at", types.Of(types.Timestamp)); err != nil {
		t.Fatal(err)
	}
	tbl.TimeIndexColumn = 1
	interval, ok := timeval.IntervalFromMicros(ttl.Microseconds())
	if !ok {
		t.Fatal("the TTL is outside the range of INTERVAL")
	}
	tbl.TTLInterval = interval
	commitCatalog(t, n, []logentry.Mutation{
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "events"), Value: mustEncode(catalog.EncodeNameTarget(tbl.Object()))},
		logentry.TablePut{Key: catalog.DescriptorKey(columnarTableID), Value: mustEncode(catalog.EncodeDescriptor(tbl))},
	})
}

// dropAppendOnlyTable commits the removal of the name and the descriptor of
// the table of createAppendOnlyTable, as DROP TABLE does, and syncs it.
func dropAppendOnlyTable(t *testing.T, n *Node) {
	t.Helper()
	commitCatalog(t, n, []logentry.Mutation{
		logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "events")},
		logentry.TableDelete{Key: catalog.DescriptorKey(columnarTableID)},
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

// appendEvents commits an append of one row for each time of times to the
// table of createAppendOnlyTable on Shard 0, and waits for its apply.
func appendEvents(t *testing.T, n *Node, times ...time.Time) {
	t.Helper()
	appendEventsTo(t, n.global, times...)
}

// appendEventsTo is appendEvents on the shard sh.
func appendEventsTo(t *testing.T, sh *shardUnit, times ...time.Time) {
	t.Helper()
	ans, err := sh.adj.Commit(t.Context(), appendRequest(t, sh, times...))
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commit the append = %+v, %v", ans, err)
	}
	sh.adj.Release(ans.LSN)
	if err := waitShardAppliedLSN(t.Context(), sh, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

// appendRequest returns the request of an append of one row for each time
// of times to the table of createAppendOnlyTable on the shard sh.
func appendRequest(t *testing.T, sh *shardUnit, times ...time.Time) commitrequest.Request {
	t.Helper()
	seqKey, err := keyspace.ColumnarSeqKey(columnarTableID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	a := logentry.ColumnarAppend{
		TableID: columnarTableID, TimeIndexColumnID: 1,
		Columns: []logentry.ColumnarColumnSpec{{ColumnID: 1, Kind: uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)}},
	}
	for _, at := range times {
		us := at.UnixMicro()
		a.PartitionDay = logentry.PartitionDayOf(us)
		a.Timestamps = append(a.Timestamps, us)
		payload := binary.AppendVarint(nil, us)
		row := binary.AppendUvarint(binary.AppendUvarint(nil, 1), uint64(len(payload))+1)
		a.Rows = append(a.Rows, append(row, payload...))
	}
	return commitrequest.Request{
		Snapshot:        sh.log.CommittedLSN(),
		ColumnarAppends: []commitrequest.ColumnarAppend{{SeqKey: seqKey, ColumnarAppend: a}},
		Catalog:         sh.catalogVersion(),
	}
}

// partitionsOf returns the days of the table of createAppendOnlyTable that
// Shard 0 reads.
func partitionsOf(t *testing.T, n *Node) []columnar.Partition {
	t.Helper()
	v, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	ps, err := v.Columnar().Partitions(columnarTableID)
	if err != nil {
		t.Fatal(err)
	}
	return ps
}

// TestAdvanceTransitionsExpiresTheDaysPastTheirTTL appends rows to two
// days, makes a checkpoint, and moves the virtual clock past the TTL of the
// first day. AdvanceTransitions commits one entry that removes the first day
// alone, and returns after its apply. After a checkpoint makes the removal
// durable, the part of the day stays on the disk while a View that the test
// took before holds it, and leaves the disk once the View closed.
func TestAdvanceTransitionsExpiresTheDaysPastTheirTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		vc := clock.NewVirtual(fixedClock{start})
		n, fsys := columnarNode(t, vc, nil)
		createAppendOnlyTable(t, n, 24*time.Hour)
		appendEvents(t, n, start.Add(time.Hour), start.Add(2*time.Hour))
		appendEvents(t, n, start.Add(25*time.Hour))
		if err := n.checkpoint(); err != nil {
			t.Fatal(err)
		}
		if got := len(partitionsOf(t, n)); got != 2 {
			t.Fatalf("the table has %d days, want 2", got)
		}
		dir := "data/shards/" + n.global.id + "/columnar"
		parts := func() []string {
			names, err := fsys.List(dir)
			if err != nil {
				t.Fatal(err)
			}
			return slices.DeleteFunc(names, func(s string) bool { return !strings.HasSuffix(s, ".cpart") })
		}
		before := parts()
		held, err := n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}

		lsn := n.global.log.CommittedLSN()
		if err := n.AdvanceTransitions(t.Context(), vc.Now()); err != nil {
			t.Fatalf("AdvanceTransitions at the start: %v", err)
		}
		if got := len(partitionsOf(t, n)); got != 2 {
			t.Fatalf("before the TTL, the expiry leaves %d days, want 2", got)
		}
		if got := n.global.log.CommittedLSN(); got != lsn {
			t.Fatalf("before the TTL, the expiry committed the entries %d to %d, want none", lsn+1, got)
		}
		if _, err := vc.Advance(30 * time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), vc.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		ps := partitionsOf(t, n)
		if len(ps) != 1 || ps[0].Day != logentry.PartitionDayOf(start.Add(25*time.Hour).UnixMicro()) {
			t.Fatalf("after the TTL of the first day, the table has the days %+v, want the second day alone", ps)
		}
		if got := n.global.log.CommittedLSN(); got != lsn+1 {
			t.Errorf("the expiry committed the entries %d to %d, want one entry", lsn+1, got)
		}
		if got := n.global.machine.Columnar().Stats().ExpiredParts; got == 0 {
			t.Errorf("the stats count no expired part")
		}
		if err := n.checkpoint(); err != nil {
			t.Fatal(err)
		}
		// The stage of the KV Store tells the Columnar Store that
		// the state without the part is durable after the flush that the
		// checkpoint waits for, so the part is free to leave only after it
		// did: the test waits until the executor of the node is quiet.
		n.o.Executor.RunUntilQuiet()
		if got := parts(); !slices.Equal(got, before) {
			t.Errorf("while a View holds the expired part, the parts are %v, want %v", got, before)
		}
		if got, err := held.Columnar().Partitions(columnarTableID); err != nil || len(got) != 2 {
			t.Errorf("the View before the expiry reads %d days, %v, want 2", len(got), err)
		}
		if err := held.Close(); err != nil {
			t.Fatal(err)
		}
		if got := parts(); len(got) != len(before)-1 {
			t.Errorf("after the View closed, the parts are %v, want one fewer than %v", got, before)
		}
	})
}

// fixedClock is a clock that stays at one time, the base of a Virtual clock.
type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

// TestDropTableRemovesTheRowsOfAnAppendOnlyTable appends rows to the
// Append-Only table, flushes them, and drops the table on Meta. The sync of
// the catalog to the Data Shard removes its parts and its counter of the
// sequence numbers.
func TestDropTableRemovesTheRowsOfAnAppendOnlyTable(t *testing.T) {
	n, _ := columnarNode(t, clock.Real{}, nil)
	createAppendOnlyTable(t, n, 0)
	appendEvents(t, n, time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC))
	if err := n.checkpoint(); err != nil {
		t.Fatal(err)
	}
	if st := n.global.machine.Columnar().Stats(); st.Parts != 1 {
		t.Fatalf("the table has %d parts, want 1", st.Parts)
	}
	dropAppendOnlyTable(t, n)
	if st := n.global.machine.Columnar().Stats(); st.Parts != 0 || len(st.Tables) != 0 {
		t.Errorf("after DROP TABLE, the columnar store has %d parts and %d tables, want none", st.Parts, len(st.Tables))
	}
	v, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	span := keyspace.ColumnarSeqGroupSpan(columnarTableID)
	found := false
	if err := v.Scan(span.Start, span.End, func(_, _ []byte) error { found = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if found {
		t.Errorf("after DROP TABLE, the counter of the sequence numbers stays")
	}
}

// TestMetricsReportTheColumnarStore appends rows, makes a checkpoint, and
// reads /metrics: the parts, the bytes of the flush, and the rows and the
// size of the table under its names.
func TestMetricsReportTheColumnarStore(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, _ := columnarNode(t, clock.Real{}, reg)
	createAppendOnlyTable(t, n, 0)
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

// TestTheExpiryLoopDoesNotStopTheProcessWhenTheAdjudicatorsStopped makes the
// order of a stop of the server: the Adjudicators stop waiting while the
// loop of the TTL expiry still runs. A hook holds the apply of the global
// shard, so the shard has a committed entry that it has not applied, and the
// next round of the loop fails with LEADER_UNAVAILABLE. The loop does not
// stop the process for it. The steps run on a goroutine of the test, because
// the executor is not quiet while the hook holds the apply.
func TestTheExpiryLoopDoesNotStopTheProcessWhenTheAdjudicatorsStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "data", Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatalf("lead: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		entries, _ := sizedEntries(t, 2)
		first := n.global.log.CommittedLSN() + 1
		paused := make(chan struct{})
		resume := make(chan struct{})
		hook := func(lsn logentry.LSN) {
			if lsn == first {
				close(paused)
				<-resume
			}
		}
		n.afterApply.Store(&hook)
		for _, data := range entries {
			lsn, err := n.global.log.Append(t.Context(), data)
			if err != nil {
				t.Fatalf("append an entry: %v", err)
			}
			if err := n.global.log.WaitCommitted(t.Context(), lsn); err != nil {
				t.Fatalf("wait for the commit of LSN %d: %v", lsn, err)
			}
		}
		<-paused
		n.leader.StopWaiting()

		sleep(t, expiryInterval)
		quiet := make(chan struct{})
		go func() {
			n.o.Executor.RunUntilQuiet()
			close(quiet)
		}()
		synctest.Wait()
		if len(*codes) != 0 {
			t.Errorf("after the Adjudicators stopped, the loop of the TTL expiry stopped the process with the codes %v", *codes)
		}

		close(resume)
		<-quiet
		if err := n.Close(t.Context(), false); err != nil {
			t.Errorf("close the node: %v", err)
		}
	})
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

// eventsTable returns the definition of the table of createAppendOnlyTable
// that Meta holds.
func eventsTable(t *testing.T, n *Node) *catalog.Table {
	t.Helper()
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	d, found, err := catalog.Get(v.Get).Descriptor(columnarTableID)
	if err != nil || !found {
		t.Fatalf("the definition of the table = %v, %v", found, err)
	}
	return d.(*catalog.Table).Clone()
}

// putTable returns the put of the definition def.
func putTable(def *catalog.Table) logentry.Mutation {
	return logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: mustEncode(catalog.EncodeDescriptor(def))}
}

// A round of the TTL expiry reads the TTLs from the catalog of Meta, so it
// expires by the TTL that the last DDL gave: DROP TTL stops the expiry of a
// Data Shard whose catalog still has the TTL, and SET TTL starts the expiry
// of a Data Shard whose catalog has none.
func TestTheExpiryReadsTheTTLOfTheLastDDL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		vc := clock.NewVirtual(fixedClock{start})
		n, _ := columnarNode(t, vc, nil)
		createAppendOnlyTable(t, n, 24*time.Hour)
		appendEvents(t, n, start.Add(time.Hour))
		def := eventsTable(t, n)
		def.TTLInterval = timeval.Interval{}
		commitMetaCatalog(t, n, []logentry.Mutation{putTable(def)})
		if _, err := vc.Advance(30 * time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), vc.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		if got := len(partitionsOf(t, n)); got != 1 {
			t.Fatalf("after DROP TTL, the expiry leaves %d days, want 1", got)
		}
		interval, _ := timeval.IntervalFromMicros((24 * time.Hour).Microseconds())
		def.TTLInterval = interval
		commitMetaCatalog(t, n, []logentry.Mutation{putTable(def)})
		if err := n.AdvanceTransitions(t.Context(), vc.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		if got := len(partitionsOf(t, n)); got != 0 {
			t.Errorf("after SET TTL, the expiry leaves %d days, want none", got)
		}
	})
}

// The sync of a change of the definition of an Append-Only table that
// changes its columns carries the columns to the Columnar Store of the Data
// Shard: the rows from before an added column hold the value of the rows
// from before it, and the layout of the table is in the state. A change of
// the TTL alone changes no column, and writes no layout.
func TestTheSyncOfAChangeOfAnAppendOnlyTableChangesItsColumns(t *testing.T) {
	n, _ := columnarNode(t, clock.Real{}, nil)
	createAppendOnlyTable(t, n, 0)
	appendEvents(t, n, time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC))
	if err := n.checkpoint(); err != nil {
		t.Fatal(err)
	}
	layout := func() bool {
		v, err := n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		found := false
		key := keyspace.ColumnarTableKey(columnarTableID)
		if err := v.Scan(key, append(slices.Clone(key), 0), func(_, _ []byte) error { found = true; return nil }); err != nil {
			t.Fatal(err)
		}
		return found
	}
	def := eventsTable(t, n)
	interval, _ := timeval.IntervalFromMicros((48 * time.Hour).Microseconds())
	def.TTLInterval = interval
	commitCatalog(t, n, []logentry.Mutation{putTable(def)})
	if layout() {
		t.Errorf("a change of the TTL alone writes the layout of the table")
	}
	if _, err := def.AddColumn("n", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	payload := binary.AppendVarint(nil, 42)
	def.Columns[1].HasOriginDefault, def.Columns[1].OriginDefault = true, append(binary.AppendUvarint(nil, uint64(len(payload))+1), payload...)
	commitCatalog(t, n, []logentry.Mutation{putTable(def)})
	if !layout() {
		t.Fatalf("the change of the columns wrote no layout of the table")
	}
	v, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	var values [][]byte
	if err := v.Columnar().Scan(columnarTableID, columnar.ScanOptions{}, func(r columnar.Row) error {
		values = append(values, r.Value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := append(append(binary.AppendUvarint(nil, 2), byte(len(payload)+1)), payload...)
	if len(values) != 1 || !strings.HasSuffix(string(values[0]), string(want)) {
		t.Errorf("the row from before the column reads %x, want it to end with the field %x", values, want)
	}
}

// A transaction that read rows of an Append-Only table at a snapshot
// before an expiry of their day, and commits after it, conflicts: the
// expiry writes the range of the rows that it removes. A transaction that
// read only rows of a day that stays commits.
func TestTheExpiryConflictsWithAReadOfTheRowsThatItRemoves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		vc := clock.NewVirtual(fixedClock{start})
		n, _ := columnarNode(t, vc, nil)
		createAppendOnlyTable(t, n, 24*time.Hour)
		appendEvents(t, n, start.Add(time.Hour), start.Add(2*time.Hour))
		appendEvents(t, n, start.Add(25*time.Hour))
		def := eventsTable(t, n)
		read := func(lo, hi time.Time) commitrequest.Request {
			lower, upper, err := txn.ColumnarRange(def, tenant.ID{}, lo.UnixMicro(), hi.UnixMicro())
			if err != nil {
				t.Fatal(err)
			}
			req := appendRequest(t, n.global, start.Add(26*time.Hour))
			req.Reads = []commitrequest.Range{{Lower: lower, Upper: upper}}
			return req
		}
		expired := read(start.Add(time.Hour), start.Add(time.Hour))
		kept := read(start.Add(25*time.Hour), start.Add(25*time.Hour))

		lsn := n.global.log.CommittedLSN()
		if _, err := vc.Advance(30 * time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := n.AdvanceTransitions(t.Context(), vc.Now()); err != nil {
			t.Fatalf("AdvanceTransitions: %v", err)
		}
		if got := n.global.log.CommittedLSN(); got != lsn+1 {
			t.Fatalf("the expiry committed the entries %d to %d, want one entry", lsn+1, got)
		}

		ans, err := n.global.adj.Commit(t.Context(), expired)
		if err != nil {
			t.Fatal(err)
		}
		if ans.Kind != commitrequest.Aborted || ans.Reason != commitrequest.Conflict {
			t.Errorf("a transaction that read an expired row = %+v, want an abort of a conflict", ans)
		}
		ans, err = n.global.adj.Commit(t.Context(), kept)
		if err != nil {
			t.Fatal(err)
		}
		if ans.Kind != commitrequest.Committed {
			t.Fatalf("a transaction that read only a row that stays = %+v, want a commit", ans)
		}
		n.global.adj.Release(ans.LSN)
	})
}

// In a table with a tenant column, an expiry removes the rows of a day of
// every tenant, so its writes meet a read of the rows of any tenant. In a
// table with no tenant column, they meet a read of the expired rows, and
// not a read of the rows after them.
func TestExpiryWritesMeetTheReadsOfTheExpiredRows(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	day := logentry.PartitionDayOf(start.UnixMicro())
	x := logentry.ExpireColumnarParts{TableID: columnarTableID, Partitions: []logentry.ExpiredPartition{
		{PartitionDay: day, MaxTimestamp: start.Add(2 * time.Hour).UnixMicro()},
		{PartitionDay: day + 1, MaxTimestamp: start.Add(26 * time.Hour).UnixMicro()},
	}}
	acme, err := tenant.Parse("acme", "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	meets := func(def *catalog.Table, ten tenant.ID, at time.Time) bool {
		t.Helper()
		writes, err := expiryWrites(def, x)
		if err != nil {
			t.Fatal(err)
		}
		lower, upper, err := txn.ColumnarRange(def, ten, at.UnixMicro(), at.UnixMicro())
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(writes, func(w commitrequest.Range) bool {
			return bytes.Compare(w.Lower, upper) < 0 && bytes.Compare(lower, w.Upper) < 0
		})
	}

	plain := catalog.NewTable(columnarTableID)
	plain.AppendOnly = true
	for _, c := range []struct {
		at   time.Time
		want bool
	}{
		{start, true},
		{start.Add(2 * time.Hour), true},
		{start.Add(3 * time.Hour), false},
		{start.Add(25 * time.Hour), true},
		{start.Add(27 * time.Hour), false},
		{start.Add(-time.Microsecond), false},
	} {
		if got := meets(plain, tenant.ID{}, c.at); got != c.want {
			t.Errorf("with no tenant column, the writes meet a read at %v = %v, want %v", c.at, got, c.want)
		}
	}

	tenanted := plain.Clone()
	tenanted.TenantColumn = 1
	if !meets(tenanted, acme, start.Add(time.Hour)) {
		t.Errorf("with a tenant column, the writes do not meet a read of one tenant")
	}
	if !meets(tenanted, tenant.ID{}, start.Add(time.Hour)) {
		t.Errorf("with a tenant column, the writes do not meet a read of every tenant")
	}
}
