//go:build osmiatest

package node

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	draw "github.com/osmiadb/osmia/internal/testkit/choice"
)

// verify returns the check of the state of the shard sh.
func (c *colNode) verify(sh *shardUnit) StateCheck {
	c.t.Helper()
	check, err := c.n.VerifyShard(sh.id)
	if err != nil {
		c.t.Fatalf("VerifyShard %q: %v", sh.id, err)
	}
	return check
}

// checkSummary fails the test when the projection of the shard sh does not
// hold its rows, or the summary is not the lattice hash of the logical
// digest.
func (c *colNode) checkSummary(what string, sh *shardUnit) StateCheck {
	c.t.Helper()
	check := c.verify(sh)
	if !check.Projection.Match() {
		c.t.Fatalf("%s: on shard %q H_cpart of %d rows is not H_kv_sealed of %d rows", what, sh.id, check.Projection.CpartRows, check.Projection.KVRows)
	}
	if check.Summary != SummaryOf(check.Logical, ProjectionCheck{}) {
		c.t.Fatalf("%s: on shard %q the summary is not the summary of the logical digest", what, sh.id)
	}
	return check
}

// TestTheSummaryIsTheSameAtOneLSNWhateverTheFiles checks the state of a
// shard at one LSN before a seal, after the seal, and after a rewrite: the
// steps change only the projection, and the summary stays the lattice hash
// of the logical digest, while the rows that the files hold differ.
func TestTheSummaryIsTheSameAtOneLSNWhateverTheFiles(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(2, true)
	sh := shards[0]
	// Stop periodic statement_stats flushes on sh so c.run() leaves sh at the
	// same LSN before and after each seal and rewrite.
	if err := c.n.router.stats.CloseShard(sh.id); err != nil {
		t.Fatal(err)
	}
	c.insert(tns[0], 0, 100)
	c.insert(tns[1], 100, 140)
	before := c.checkSummary("before a seal", sh)
	if before.Projection.CpartRows != 0 || before.Projection.Files != 0 {
		t.Fatalf("before a seal the check read %d files and %d rows of them, want none", before.Projection.Files, before.Projection.CpartRows)
	}
	c.run()
	sealed := c.checkSummary("after a seal", sh)
	if sealed.LSN != before.LSN || sealed.Logical != before.Logical || sealed.Summary != before.Summary {
		t.Fatalf("a seal changed the summary at LSN %d (then %d)", sealed.LSN, before.LSN)
	}
	if sealed.Projection.CpartRows != 140 || sealed.Projection.KVRows != 140 {
		t.Fatalf("after a seal the sums have %d and %d rows, want 140 and 140", sealed.Projection.CpartRows, sealed.Projection.KVRows)
	}
	c.exec(tns[0], "UPDATE facts SET v = v + 1, s = 'changed' WHERE id < 30", "DELETE FROM facts WHERE id = 50")
	marked := c.checkSummary("after writes of sealed rows", sh)
	if marked.Projection.CpartRows != 109 {
		t.Fatalf("after writes of 31 sealed rows the files give %d rows, want 109 that are not marked", marked.Projection.CpartRows)
	}
	c.run()
	rewritten := c.checkSummary("after a rewrite", sh)
	if rewritten.LSN != marked.LSN || rewritten.Summary != marked.Summary {
		t.Fatalf("a rewrite changed the summary at LSN %d", rewritten.LSN)
	}
	if rewritten.Projection.CpartRows != 139 {
		t.Fatalf("after the rewrite the files give %d rows, want the 139 live rows", rewritten.Projection.CpartRows)
	}
}

// TestACorruptedFileFailsTheCheck flips a byte of a .cpart file on the disk
// of a node: the check of the shard fails with ErrDataCorrupted, and stops
// the process, though no read of the cache would see it.
func TestACorruptedFileFailsTheCheck(t *testing.T) {
	c := openColNode(t)
	tns, shards := c.tenants(1, true)
	sh := shards[0]
	c.insert(tns[0], 0, 100)
	c.run()
	c.checkSummary("before the flip", sh)
	ps := parts(sh)
	if len(ps) != 1 {
		t.Fatalf("the shard has the files %v, want one", ps)
	}
	name := filepath.Join(ShardDir("data", sh.id), "columnar", fmt.Sprintf("%x.cpart", ps[0].Hash))
	f, err := c.disk.OpenReadWrite(name)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	at := int64(ps[0].Meta.GetSizeBytes() / 2)
	_, err = f.ReadAt(b, at)
	if err == nil {
		b[0] ^= 0x10
		_, err = f.WriteAt(b, at)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	_, err = c.n.VerifyShard(sh.id)
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("VerifyShard of a shard with a flipped byte = %v, want ErrDataCorrupted", err)
	}
	if len(*c.codes) == 0 {
		t.Fatal("the check of a corrupted file did not stop the process")
	}
	*c.codes = nil
}

// pbtSteps is the most steps of a run of TestTheProjectionCheckFollowsRandomWrites.
const pbtSteps = 40

// runProjectionChecks runs random writes, seals, rewrites, purges, and
// truncates on a node from the choices of src, and checks the state of each
// Data Shard after each step: the projection holds the rows, and a step of
// the Columnar Store keeps the summary of the state.
func runProjectionChecks(t *testing.T, src *draw.Source) (sealed, rewritten uint64) {
	c := openColNode(t)
	tns, _ := c.tenants(3, true)
	shards := c.n.dataShards
	next := 0
	var trace []string
	summaries := func() []StateCheck {
		t.Helper()
		out := make([]StateCheck, len(shards))
		for i, sh := range shards {
			check, err := c.n.VerifyShard(sh.id)
			if err == nil && (!check.Projection.Match() || check.Summary != SummaryOf(check.Logical, ProjectionCheck{})) {
				err = fmt.Errorf("on shard %q H_cpart of %d rows is not H_kv_sealed of %d rows", sh.id, check.Projection.CpartRows, check.Projection.KVRows)
			}
			if err != nil {
				t.Fatalf("%v\n%s", err, strings.Join(trace, "\n"))
			}
			out[i] = check
		}
		return out
	}
	src.Repeat("step", pbtSteps, func(int) {
		tn := draw.Pick(src, tns)
		switch src.IntN(7) {
		case 0, 1:
			n := 1 + src.IntN(80)
			trace = append(trace, fmt.Sprintf("insert %d rows of %v", n, tn))
			c.insert(tn, next, next+n)
			next += n
		case 2:
			lo, n := src.IntN(max(next, 1)), src.IntN(40)
			trace = append(trace, fmt.Sprintf("update %d rows of %v from %d", n, tn, lo))
			c.exec(tn, fmt.Sprintf("UPDATE facts SET v = v + 1, s = 'u%d' WHERE id >= %d AND id < %d", lo, lo, lo+n))
		case 3:
			lo, n := src.IntN(max(next, 1)), src.IntN(20)
			trace = append(trace, fmt.Sprintf("delete %d rows of %v from %d", n, tn, lo))
			c.exec(tn, fmt.Sprintf("DELETE FROM facts WHERE id >= %d AND id < %d", lo, lo+n))
		case 4, 5:
			before := summaries()
			trace = append(trace, "run the steps")
			c.run()
			after := summaries()
			for i := range before {
				if after[i].LSN == before[i].LSN && after[i].Summary != before[i].Summary {
					t.Fatalf("a step of the Columnar Store changed the summary of shard %q at LSN %d\n%s", shards[i].id, before[i].LSN, strings.Join(trace, "\n"))
				}
			}
		case 6:
			if src.Bool() {
				trace = append(trace, fmt.Sprintf("purge %v", tn))
				c.exec(tn, "PURGE TENANT")
			} else {
				trace = append(trace, fmt.Sprintf("truncate %v", tn))
				c.exec(tn, "TRUNCATE TABLE facts")
			}
		}
		summaries()
	})
	s := c.n.columnarMustStats(t)
	return s.SealBytes, s.RewriteBytes
}

// projectionCheckSeeds is the number of seeds of
// TestTheProjectionCheckFollowsRandomWrites.
const projectionCheckSeeds = 8

// TestTheProjectionCheckFollowsRandomWrites runs random steps on a node
// from several seeds: after each step, the projection of each shard holds
// its rows, and a step of the Columnar Store keeps the summary. The seeds
// must reach seals and rewrites, so that a pass means something.
func TestTheProjectionCheckFollowsRandomWrites(t *testing.T) {
	var sealed, rewritten uint64
	for seed := range uint64(projectionCheckSeeds) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			s, r := runProjectionChecks(t, draw.FromSeed(seed))
			sealed, rewritten = sealed+s, rewritten+r
		})
	}
	if sealed == 0 || rewritten == 0 {
		t.Errorf("the seeds sealed %d bytes and rewrote %d bytes, want both", sealed, rewritten)
	}
}

// The lattice hash adds and takes out items in any order.
func TestTheLatticeHashIsASumOfItems(t *testing.T) {
	items := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("b")}
	var fwd, back LtHash
	for _, it := range items {
		fwd.AddItem(it)
	}
	for _, it := range slices.Backward(items) {
		back.AddItem(it)
	}
	if fwd != back {
		t.Fatal("the sum of the items depends on their order")
	}
	var without LtHash
	without.AddItem([]byte("a"))
	without.AddItem([]byte("c"))
	without.AddItem([]byte("b"))
	fwd.Sub(ltItem([]byte("b")))
	if fwd != without {
		t.Fatal("the sum less an item is not the sum of the rest")
	}
	var one LtHash
	one.AddItem([]byte("b"))
	if fwd == back || one.Sum() == (LtHash{}).Sum() {
		t.Fatal("the sums of different items are the same")
	}
}

// TestTheCheckHoldsAfterAChangeOfTheColumns seals rows, and changes the
// columns of the table: ADD COLUMN, DROP COLUMN, and ADD FIELD and DROP
// FIELD of a Struct column. The sizes that the files hold are then not the
// sizes of the rows now, and the projection still holds the rows. More rows
// and a seal of them after the change keep the summary at one LSN, as on
// two replicas that sealed different rows.
func TestTheCheckHoldsAfterAChangeOfTheColumns(t *testing.T) {
	const (
		factsRow  = "INSERT INTO facts (id, v, s, d, ts) VALUES %s"
		structRow = "INSERT INTO sfacts (id, v, st) VALUES %s"
	)
	for _, tc := range []struct {
		name, alter string
		// insert and row make the insert of rows before the change, and
		// after make the insert after it, of the ID %[1]d.
		insert, row, afterInsert, afterRow string
	}{
		{"add column", "ALTER TABLE facts ADD COLUMN w Nullable(INT64)",
			factsRow, "(%[1]d, %[1]d, 's%[1]d', %[1]d.25, TIMESTAMP '2026-01-01T00:00:00Z')",
			"INSERT INTO facts (id, v, s, d, ts, w) VALUES %s", "(%[1]d, %[1]d, 's%[1]d', %[1]d.25, TIMESTAMP '2026-01-01T00:00:00Z', %[1]d)"},
		{"drop column", "ALTER TABLE facts DROP COLUMN s",
			factsRow, "(%[1]d, %[1]d, 's%[1]d', %[1]d.25, TIMESTAMP '2026-01-01T00:00:00Z')",
			"INSERT INTO facts (id, v, d, ts) VALUES %s", "(%[1]d, %[1]d, %[1]d.25, TIMESTAMP '2026-01-01T00:00:00Z')"},
		{"add field", "ALTER TABLE sfacts ALTER COLUMN st ADD FIELD c Nullable(INT64)",
			structRow, "(%[1]d, %[1]d, STRUCT(%[1]d AS a, %[1]d AS b))",
			structRow, "(%[1]d, %[1]d, CAST(STRUCT(%[1]d AS a, %[1]d AS b, %[1]d AS c) AS Struct(a INT64, b Nullable(INT64), c Nullable(INT64))))"},
		{"drop field", "ALTER TABLE sfacts ALTER COLUMN st DROP FIELD b",
			structRow, "(%[1]d, %[1]d, STRUCT(%[1]d AS a, %[1]d AS b))",
			structRow, "(%[1]d, %[1]d, STRUCT(%[1]d AS a))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openColNode(t)
			c.ddl("CREATE TABLE sfacts (tn tk_string, id INT64, v INT64, st Struct(a INT64, b Nullable(INT64)), PRIMARY KEY (id)) TENANT KEY (tn)")
			tns, shards := c.tenants(1, true)
			tn, sh := tns[0], shards[0]
			insert := func(stmt, row string, lo, hi int) {
				t.Helper()
				var values []string
				for id := lo; id < hi; id++ {
					values = append(values, fmt.Sprintf(row, id))
				}
				c.exec(tn, fmt.Sprintf(stmt, strings.Join(values, ", ")))
			}
			insert(tc.insert, tc.row, 0, 100)
			c.run()
			if ps := parts(sh); len(ps) != 1 {
				t.Fatalf("the shard has the files %v, want one", ps)
			}
			c.checkSummary("before the change", sh)
			c.ddl(tc.alter)
			if err := c.syncCatalog(); err != nil {
				t.Fatal(err)
			}
			if check := c.checkSummary("after the change", sh); check.Projection.CpartRows != 100 {
				t.Fatalf("after the change the files give %d rows, want 100", check.Projection.CpartRows)
			}
			insert(tc.afterInsert, tc.afterRow, 100, 200)
			before := c.checkSummary("after more rows", sh)
			c.run()
			after := c.checkSummary("after a seal of more rows", sh)
			if after.LSN != before.LSN || after.Summary != before.Summary {
				t.Fatalf("a seal changed the summary at LSN %d (then %d)", after.LSN, before.LSN)
			}
			if after.Projection.CpartRows != 200 {
				t.Fatalf("after the seal the files give %d rows, want 200", after.Projection.CpartRows)
			}
		})
	}
}
