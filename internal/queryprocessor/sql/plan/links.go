package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// checkReads returns the reads of the checks of the links of the plan p, a
// statement that writes a table: for each link that the statement writes,
// the read of the key of the row of its target, and, when the statement
// removes rows, for each link that points to the table, the read of the
// rows that point to a removed row. An UPDATE and DO UPDATE do not change
// the primary key, so only DELETE removes rows. A check reads whatever the
// rows are, so the reads depend only on the statement.
func checkReads(p Plan) []Read {
	var t catalog.TableRef
	var removes bool
	var updateTargets []int
	switch p := p.(type) {
	case *Insert:
		t = p.Table.TableRef
	case *Update:
		t = p.Scan.Table.TableRef
		updateTargets = p.Targets
	case *Delete:
		t, removes = p.Scan.Table.TableRef, true
	default:
		return nil
	}
	if t.Links == nil {
		return nil
	}
	var reads []Read
	if !removes {
		for i := range t.Links.TableTargets {
			target := &t.Links.TableTargets[i]
			if updateTargets != nil && !slices.ContainsFunc(target.Columns, func(pos int) bool { return slices.Contains(updateTargets, pos) }) {
				continue
			}
			reads = append(reads, Read{ReadName: target.ReadName(), Check: true})
		}
		return reads
	}
	for i := range t.Links.TableIncoming {
		for _, rn := range t.Links.TableIncoming[i].ReadNames() {
			reads = append(reads, Read{ReadName: rn, Check: true})
		}
	}
	return reads
}
