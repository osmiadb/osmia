package node

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/node/internal/colbuild"
	"github.com/osmiadb/osmia/internal/process/memlimit"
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
			n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "data", Clock: vc, Stop: h.Stop, MemoryBudget: tc.budget}))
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

			if got := n.memory.HasLimit(); got != (tc.budget > 0) {
				t.Fatalf("HasLimit() = %t with a budget of %d", got, tc.budget)
			}
			if got, want := n.memory.Used(memlimit.Memtables), n.pool.Stats().MemtableBytes; got != want || got <= 0 {
				t.Errorf("Used(Memtables) = %d, the Pool holds %d bytes of memtables, want the same bytes, more than 0", got, want)
			}
			if got, want := n.memory.Used(memlimit.ColumnarChunkCache), n.colCache.Bytes(); got != want || got <= 0 {
				t.Errorf("Used(ColumnarChunkCache) = %d, the cache holds %d bytes, want the same bytes, more than 0", got, want)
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
