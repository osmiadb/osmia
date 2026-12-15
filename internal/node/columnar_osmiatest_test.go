//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestTheDefectOfASealThatDropsARowIsSeen turns on the defect
// cpart_seal_drops_a_row: the file of a seal of 100 rows of a tenant holds
// 99 rows.
func TestTheDefectOfASealThatDropsARowIsSeen(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	c.insert(tns[0], 0, 100)
	testport.SetDefect("cpart_seal_drops_a_row", true)
	defer testport.SetDefect("cpart_seal_drops_a_row", false)
	c.run()
	if ps := parts(shards[0]); len(ps) != 1 || ps[0].Meta.GetRowCount() != 99 {
		t.Fatalf("with the defect the shard has the files %v, want one file of 99 rows", ps)
	}
}

// TestTheDefectOfASealThatDropsARowDropsOneRowOfATableWithNoTenantColumn
// turns on the defect cpart_seal_drops_a_row: the file of a seal of 100
// rows of a table with no tenant column holds 99 rows.
func TestTheDefectOfASealThatDropsARowDropsOneRowOfATableWithNoTenantColumn(t *testing.T) {
	c := openColNode(t)
	c.ddl("CREATE TABLE global_facts (id INT64, v INT64, PRIMARY KEY (id))")
	var values []string
	for id := range 100 {
		values = append(values, fmt.Sprintf("(%d, %d)", id, id))
	}
	c.exec(tenant.Key{}, "INSERT INTO global_facts (id, v) VALUES "+strings.Join(values, ", "))
	testport.SetDefect("cpart_seal_drops_a_row", true)
	defer testport.SetDefect("cpart_seal_drops_a_row", false)
	c.run()
	if ps := parts(c.n.global); len(ps) != 1 || ps[0].Meta.GetRowCount() != 99 {
		t.Fatalf("with the defect the Global Shard has the files %v, want one file of 99 rows", ps)
	}
}

// sealedHashes runs the same statements on a new node, seals them, and
// returns the hashes of the files of the shard of the tenant.
func sealedHashes(t *testing.T) []string {
	t.Helper()
	c := openColNode(t)
	tns, shards := c.tenants(2, true)
	c.insert(tns[0], 0, 50)
	c.insert(tns[1], 100, 150)
	c.run()
	var out []string
	for _, p := range parts(shards[0]) {
		out = append(out, fmt.Sprintf("%x", p.Hash))
	}
	if len(out) == 0 {
		t.Fatal("the seal wrote no file")
	}
	return out
}

// TestTwoReplicasSealTheSameBytes seals the same rows on two nodes: the
// files have the same hashes. With the defect cpart_non_deterministic_bytes
// they differ.
func TestTwoReplicasSealTheSameBytes(t *testing.T) {
	a, b := sealedHashes(t), sealedHashes(t)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatalf("two nodes sealed the files %v and %v, want the same", a, b)
	}
	testport.SetDefect("cpart_non_deterministic_bytes", true)
	defer testport.SetDefect("cpart_non_deterministic_bytes", false)
	a, b = sealedHashes(t), sealedHashes(t)
	if fmt.Sprint(a) == fmt.Sprint(b) {
		t.Fatalf("with the defect two nodes sealed the same files %v", a)
	}
}

// corruptedRewrite seals rows, corrupts the file in the middle, opens the
// node again, and marks a fifth of the rows, so that a pass rewrites the
// file. It returns the exit codes of the stops of the process and the
// files after the pass.
func corruptedRewrite(t *testing.T) ([]int, []statemachine.ColumnarPart) {
	t.Helper()
	h, _, codes := testHalter()
	fsys := vfs.NewMem()
	vc := clock.NewVirtual(clock.Real{})
	var n *Node
	open := func() *colNode {
		var err error
		n, err = Open(withExecutor(t, Options{FS: fsys, Dir: "data", Clock: vc, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		n.columnar.sealRows = 64
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return &colNode{t: t, n: n, p: p, vc: vc, codes: new([]int)}
	}
	c := open()
	c.ddl("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
		"CREATE TABLE facts (tn tk_string, id INT64, v INT64, s STRING, d DECIMAL(10, 2), ts TIMESTAMP, b Nullable(BYTES), PRIMARY KEY (id)) TENANT KEY (tn)")
	tns, shards := c.tenants(1, true)
	c.insert(tns[0], 0, 100)
	c.run()
	ps := parts(shards[0])
	if len(ps) != 1 {
		t.Fatalf("the shard has the files %v, want one", ps)
	}
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(ShardDir("data", shards[0].id), "columnar", fmt.Sprintf("%x.cpart", ps[0].Hash))
	data, err := vfs.ReadFile(fsys, name)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/3] ^= 0xff
	if err := fsys.Remove(name); err != nil {
		t.Fatal(err)
	}
	f, err := fsys.Create(name)
	if err == nil {
		_, err = f.Write(data)
		err = errors.Join(err, f.Close())
	}
	if err != nil {
		t.Fatal(err)
	}
	c = open()
	defer func() { _ = n.Close(context.Background(), false) }()
	c.exec(tns[0], "UPDATE facts SET v = 0 WHERE id < 30")
	runColumnar(t, n, vc)
	return *codes, parts(n.byID[shards[0].id])
}

// TestARewriteOfACorruptedFileStopsTheProcess rewrites a file whose bytes
// do not match their checksum: the process stops. With the defect
// cpart_read_skips_checksums, the rewrite retires the file and the process
// goes on.
func TestARewriteOfACorruptedFileStopsTheProcess(t *testing.T) {
	codes, ps := corruptedRewrite(t)
	if len(codes) == 0 {
		t.Fatalf("a rewrite of a corrupted file left the files %v and did not stop the process", ps)
	}
	testport.SetDefect("cpart_read_skips_checksums", true)
	defer testport.SetDefect("cpart_read_skips_checksums", false)
	codes, ps = corruptedRewrite(t)
	if len(codes) != 0 || len(ps) != 0 {
		t.Fatalf("with the defect the process stopped with %v and the shard has the files %v, want no stop and no file", codes, ps)
	}
}

// TestTheSmallThresholdsShortenThePassOfTheSteps opens a node without and
// with the small thresholds: a pass of the steps of the projection after a
// pass with no work starts after columnarPassInterval, and after
// smallPassInterval with the small thresholds.
func TestTheSmallThresholdsShortenThePassOfTheSteps(t *testing.T) {
	for _, small := range []bool{false, true} {
		testport.SetSmallThresholds(small)
		c := openColNode(t)
		testport.SetSmallThresholds(false)
		want := columnarPassInterval
		if small {
			want = smallPassInterval
		}
		if got := c.n.columnar.passInterval; got != want {
			t.Errorf("with the small thresholds %v the time between two passes is %s, want %s", small, got, want)
		}
	}
}
