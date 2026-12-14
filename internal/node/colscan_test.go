package node

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// cpartFS is a disk that counts the bytes that its readers read from the
// .cpart files.
type cpartFS struct {
	vfs.FS
	read *atomic.Int64
}

func (c cpartFS) Open(name string) (vfs.File, error) {
	f, err := c.FS.Open(name)
	if err != nil || !strings.HasSuffix(name, ".cpart") {
		return f, err
	}
	return cpartFile{File: f, read: c.read}, nil
}

type cpartFile struct {
	vfs.File
	read *atomic.Int64
}

func (f cpartFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	f.read.Add(int64(n))
	return n, err
}

func (f cpartFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	f.read.Add(int64(n))
	return n, err
}

// openCountedNode opens a node as openColNodeWith does, on a disk that
// counts the bytes that it reads from the .cpart files in the counter that
// it returns.
func openCountedNode(t *testing.T, sealRows int64) (*colNode, *atomic.Int64) {
	t.Helper()
	read := &atomic.Int64{}
	c := openColNodeWith(t, func(fsys vfs.FS) vfs.FS { return cpartFS{FS: fsys, read: read} }, sealRows)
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
		for lo := 0; lo < rows; lo += 256 {
			var values []string
			for id := lo; id < lo+256; id++ {
				values = append(values, fmt.Sprintf("(%d, %d, 's%d', $b)", id, id%1000, id%7))
			}
			if _, err := c.p.ExecuteTx(t.Context(), tn, []queryprocessor.Step{{SQL: "INSERT INTO facts (id, v, s, b) VALUES " + strings.Join(values, ", "), Params: blob}}, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		c.run()
		if ps := parts(sh); len(ps) == 0 {
			t.Fatalf("with BYTES of %d bytes, the seal wrote no file", size)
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
	}
}
