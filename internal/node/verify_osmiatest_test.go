//go:build osmiatest

package node

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestTheCheckSeesTheDefectsOfTheProjection turns on each defect that
// breaks the projection of a shard: an update of a sealed row that sets no
// mark, a seal that leaves a row out of its file, and a seal that writes a
// wrong size of a row. The projection then does not hold the rows, and the
// summary of the state is not the summary of its logical digest, though the
// logical digest is the same. The check sees a missing mark and a missing
// row also after an ADD COLUMN, when the tuples hold no size of a row.
func TestTheCheckSeesTheDefectsOfTheProjection(t *testing.T) {
	for _, c := range []struct {
		defect string
		// afterSeal is true when the defect is on for a write after the
		// seal, and false when it is on for the seal.
		afterSeal bool
		// addColumn is true when a column is added before the rows.
		addColumn bool
	}{
		{"cpart_skip_mark_on_write", true, false},
		{"cpart_seal_drops_a_row", false, false},
		{"cpart_non_deterministic_bytes", false, false},
		{"cpart_skip_mark_on_write", true, true},
		{"cpart_seal_drops_a_row", false, true},
	} {
		t.Run(fmt.Sprintf("%s/add column %t", c.defect, c.addColumn), func(t *testing.T) {
			n := openColNode(t)
			tns, shards := n.tenants(1, true)
			tn, sh := tns[0], shards[0]
			if c.addColumn {
				n.ddl("ALTER TABLE facts ADD COLUMN w Nullable(INT64)")
				if err := n.syncCatalog(); err != nil {
					t.Fatal(err)
				}
			}
			n.insert(tn, 0, 100)
			if !c.afterSeal {
				testport.SetDefect(c.defect, true)
			}
			n.run()
			if c.afterSeal {
				testport.SetDefect(c.defect, true)
				n.exec(tn, "UPDATE facts SET v = v + 1 WHERE id = 7")
			}
			testport.SetDefect(c.defect, false)
			check := n.verify(sh)
			if check.Projection.Match() {
				t.Fatalf("with the defect %s H_cpart is H_kv_sealed", c.defect)
			}
			if check.Summary == SummaryOf(check.Logical, ProjectionCheck{}) {
				t.Fatalf("with the defect %s the summary is the summary of the logical digest", c.defect)
			}
		})
	}
}
