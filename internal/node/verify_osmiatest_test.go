//go:build osmiatest

package node

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestTheCheckSeesTheDefectsOfTheProjection turns on each defect that
// breaks the projection of a shard: an update of a sealed row that sets no
// mark, a seal that leaves a row out of its file, and a seal that writes a
// wrong size of a row. The projection then does not hold the rows, and the
// summary of the state is not the summary of its logical digest, though the
// logical digest is the same.
func TestTheCheckSeesTheDefectsOfTheProjection(t *testing.T) {
	for _, c := range []struct {
		defect string
		// afterSeal is true when the defect is on for a write after the
		// seal, and false when it is on for the seal.
		afterSeal bool
	}{
		{"cpart_skip_mark_on_write", true},
		{"cpart_seal_drops_a_row", false},
		{"cpart_non_deterministic_bytes", false},
	} {
		t.Run(c.defect, func(t *testing.T) {
			n := openColNode(t)
			tns, shards := n.tenants(1, true)
			tn, sh := tns[0], shards[0]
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
