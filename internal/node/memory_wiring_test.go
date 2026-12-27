package node

import (
	"context"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TestTheNodeAccountsItsMemtablesAndChunkCache seals a Row Group of a table
// and reads it from its file, so that the memtables and the chunk cache both
// hold bytes: the accounts of the budget of the node hold the same bytes as
// their owners, with and without a limit, and Close gives back every byte.
func TestTheNodeAccountsItsMemtablesAndChunkCache(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, codes := testHalter()
			vc := clock.NewVirtual(clock.Real{})
			reg, err := metrics.NewRegistry(func() uint64 { return 0 }, tc.budget)
			if err != nil {
				t.Fatalf("metrics.NewRegistry: %v", err)
			}
			n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "data", Clock: vc, Stop: h.Stop, MemoryBudget: tc.budget, Metrics: reg}))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = n.Close(context.Background(), false)
				}
			}()
			p, err := n.Lead(t.Context())
			if err != nil {
				t.Fatalf("Lead: %v", err)
			}
			if err := ddlOn(t.Context(), p, "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
				"CREATE TABLE facts (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"); err != nil {
				t.Fatal(err)
			}
			tn := tkTenant(t, p, "a")
			for lo := 0; lo < colpart.RowGroupRows; lo += 256 {
				var values []string
				for id := lo; id < lo+256; id++ {
					values = append(values, fmt.Sprintf("(%d, %d)", id, id))
				}
				if err := execOn(t.Context(), p, tn, "INSERT INTO facts (id, v) VALUES "+strings.Join(values, ", ")); err != nil {
					t.Fatal(err)
				}
			}
			// A step of the Columnar Store waits for the pace of the bytes of
			// the steps before it, so one pass does not always seal the rows.
			for range 100 {
				if _, err := vc.Advance(colbuild.PassInterval); err != nil {
					t.Fatal(err)
				}
				n.columnar.Wake()
				n.o.Executor.RunUntilQuiet()
				var rows collectRows
				if err := p.Query(t.Context(), tn, "SELECT sum(v) AS s FROM facts WHERE v >= 0", nil, &rows); err != nil {
					t.Fatal(err)
				}
				if n.colCache.Bytes() > 0 {
					break
				}
			}

			if err := execOn(t.Context(), p, tn, fmt.Sprintf("INSERT INTO facts (id, v) VALUES (%d, %d)", colpart.RowGroupRows+1, 1)); err != nil {
				t.Fatal(err)
			}
			target := n.dataShards[len(n.dataShards)-1]
			var maxBuf int64
			for _, sh := range n.dataShards {
				if st, err := sh.machine.TableStats(); err == nil && st.WriteBufferBytes > maxBuf {
					maxBuf = st.WriteBufferBytes
					target = sh
				}
			}
			if got, want := n.memory.Used(memlimit.Memtables), n.pool.Stats().MemtableBytes; got != want || got <= 0 {
				t.Errorf("before Checkpoint: Used(Memtables) = %d, pool = %d, want equal and > 0", got, want)
			}
			heldView, err := target.machine.Views().View()
			if err != nil {
				t.Fatalf("View: %v", err)
			}
			for _, sh := range n.dataShards {
				if err := sh.machine.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint(%s): %v", sh.id, err)
				}
			}
			if got := n.memory.Used(memlimit.PinnedMemtables); got <= 0 || got != n.pool.PinnedMemoryBytes() {
				t.Errorf("Used(PinnedMemtables) = %d, pool = %d, want equal and > 0", got, n.pool.PinnedMemoryBytes())
			}
			if err := heldView.Close(); err != nil {
				t.Fatalf("heldView.Close: %v", err)
			}
			for _, sh := range n.dataShards {
				if err := sh.machine.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint after close(%s): %v", sh.id, err)
				}
			}
			if got := n.memory.Used(memlimit.PinnedMemtables); got != 0 {
				t.Errorf("Used(PinnedMemtables) after view close = %d, want 0", got)
			}

			// Exercise WatchReadRecords rise and release on Watch cancel.
			var rawID [ids.WatchIDSize]byte
			binary.BigEndian.PutUint64(rawID[8:], 42)
			wid, err := ids.WatchIDFromBytes(rawID[:])
			if err != nil {
				t.Fatal(err)
			}
			wh, _, err := n.watches.RegisterProvisional(t.Context(), watchreg.Spec{
				ID:              wid,
				ShardID:         target.id,
				BasePos:         watchreg.Pos{LSN: target.machine.AppliedLSN(), CatalogVersion: ids.CatalogVersion(target.catalogVersion()), ShardMapEpoch: n.router.currentMap().Epoch},
				LocalReads:      []commitrequest.Range{commitrequest.Point([]byte("k"))},
				ReadRecordBytes: 512,
			})
			if err != nil {
				t.Fatalf("RegisterProvisional: %v", err)
			}
			if got := n.memory.Used(memlimit.WatchReadRecords); got != 512 {
				t.Errorf("Used(WatchReadRecords) = %d, want 512", got)
			}
			wh.Close()
			if got := n.memory.Used(memlimit.WatchReadRecords); got != 0 {
				t.Errorf("Used(WatchReadRecords) after Close = %d, want 0", got)
			}

			// Read rows by primary key after Checkpoint so TableReaders and
			// BlockCache are populated.
			var rows collectRows
			if err := p.Query(t.Context(), tn, "SELECT id, v FROM facts WHERE id = 0", nil, &rows); err != nil {
				t.Fatal(err)
			}

			if got := n.memory.HasLimit(); got != (tc.budget > 0) {
				t.Fatalf("HasLimit() = %t with a budget of %d", got, tc.budget)
			}
			if got, want := n.memory.Used(memlimit.Memtables), n.pool.Stats().MemtableBytes; got != want {
				t.Errorf("Used(Memtables) = %d, the Pool holds %d bytes of memtables, want equal", got, want)
			}
			if got, want := n.memory.Used(memlimit.ColumnarChunkCache), n.colCache.Bytes(); got != want || got <= 0 {
				t.Errorf("Used(ColumnarChunkCache) = %d, the cache holds %d bytes, want the same bytes, more than 0", got, want)
			}
			if got := n.memory.Used(memlimit.ColumnarPartMeta); got <= 0 {
				t.Errorf("Used(ColumnarPartMeta) = %d, want > 0", got)
			}
			if got := n.memory.Used(memlimit.TableReaders); got <= 0 {
				t.Errorf("Used(TableReaders) = %d, want > 0", got)
			}
			if got := n.memory.Used(memlimit.BlockCache); got <= 0 || got != n.pool.CacheBytes() {
				t.Errorf("Used(BlockCache) = %d, pool.CacheBytes() = %d, want equal and > 0", got, n.pool.CacheBytes())
			}
			// A query with no tenant binds on the Meta processor, and no
			// Data Shard binds for it.
			beforeMeta := n.memory.Used(memlimit.PlanCache)
			if beforeMeta <= 0 {
				t.Fatalf("Used(PlanCache) before meta query = %d, want > 0", beforeMeta)
			}
			if err := p.Query(t.Context(), tenant.Key{}, "SELECT 1 AS meta_bound", nil, &collectRows{}); err != nil {
				t.Fatal(err)
			}
			if got := n.memory.Used(memlimit.PlanCache); got <= beforeMeta {
				t.Errorf("Used(PlanCache) after a query of the Meta processor = %d, want > %d", got, beforeMeta)
			}

			// The collectors of a scrape run at the same time, and one of them
			// can open a table Reader after the collector of the memory read
			// its value. The first scrape opens those Readers, so that the
			// second one reads values that no longer change.
			scrapeMetricLines(t, reg)
			lines := scrapeMetricLines(t, reg)
			for u := range memlimit.Users() {
				rule := u.Rule()
				key := fmt.Sprintf(`osmia_memory_bytes{use="%s"}`, rule.Name)
				line, present := lines[key]
				if !rule.Counted {
					if present {
						t.Errorf("uncounted user %q appeared in /metrics: %q", rule.Name, line)
					}
					continue
				}
				if !present {
					t.Errorf("missing /metrics series %s", key)
					continue
				}
				fields := strings.Fields(line)
				if len(fields) != 2 {
					t.Errorf("malformed /metrics line %q", line)
					continue
				}
				val, err := strconv.ParseFloat(fields[1], 64)
				if err != nil {
					t.Errorf("parse %q: %v", line, err)
					continue
				}
				if rule.Name == "block_cache" && val <= 0 {
					t.Errorf("osmia_memory_bytes{use=\"block_cache\"} = %v, want > 0", val)
				}
				if int64(val) != n.memory.Used(u) {
					t.Errorf("series %s = %v, Budget.Used = %d", key, val, n.memory.Used(u))
				}
			}

			closed = true
			if err := n.Close(context.Background(), true); err != nil {
				t.Fatalf("Close: %v", err)
			}
			for u := range memlimit.Users() {
				if got := n.memory.Used(u); got != 0 {
					t.Errorf("after Close: Used(%s) = %d, want 0", u.Rule().Name, got)
				}
			}
			if len(*codes) != 0 {
				t.Errorf("the process stopped with the exit codes %v", *codes)
			}
		})
	}
}
