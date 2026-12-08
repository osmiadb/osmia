package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
)

// setsKey reports whether SET of a statement that changes rows of t, with
// the columns at targets, changes their primary keys or tenant column.
func setsKey(t access.Table, targets []int) bool {
	return slices.ContainsFunc(targets, func(pos int) bool {
		id := t.Def.Columns[pos].ID
		return slices.Contains(t.Def.PrimaryKey.Columns, id) || (t.Def.HasTenant() && id == t.Def.TenantColumn)
	})
}

// checkReads returns the reads of the checks of the links of the plan p, a
// statement that writes a table: for each link that the statement writes,
// the read of the key of the row of its target, and, when the statement
// removes rows or changes their primary keys, for each link that points to
// the table, the read of the rows that point to a removed row. A check
// reads whatever the rows are, so the reads depend only on the statement.
func checkReads(p Plan) []Read {
	var t access.Table
	var writes, removes bool
	var updateTargets []int
	switch p := p.(type) {
	case *Insert:
		t, writes = p.Table.Table, true
		if c := p.OnConflict; c != nil && c.Update != nil {
			removes = setsKey(t, c.Update.Targets)
		}
	case *Update:
		t = p.Scan.Table.Table
		updateTargets = p.Targets
		writes = true
		removes = setsKey(t, p.Targets)
	case *Delete:
		t, removes = p.Scan.Table.Table, true
	default:
		return nil
	}
	if t.Links == nil {
		return nil
	}
	setsTenant := t.Def.HasTenant() && slices.ContainsFunc(updateTargets, func(pos int) bool {
		return t.Def.Columns[pos].ID == t.Def.TenantColumn
	})
	var reads []Read
	if writes {
		for i := range t.Links.Targets {
			target := &t.Links.Targets[i]
			if updateTargets != nil && !setsTenant && !slices.Contains(updateTargets, target.Column) {
				continue
			}
			reads = append(reads, Read{ObjectType: "TABLE", ReadName: target.ReadName(), Check: true})
		}
		for i := range t.Links.TableTargets {
			target := &t.Links.TableTargets[i]
			if updateTargets != nil && !setsTenant && !slices.ContainsFunc(target.Columns, func(pos int) bool { return slices.Contains(updateTargets, pos) }) {
				continue
			}
			reads = append(reads, Read{ObjectType: "TABLE", ReadName: target.ReadName(), Check: true})
		}
	}
	if removes {
		for i := range t.Links.Incoming {
			reads = append(reads, Read{ObjectType: "TABLE", ReadName: t.Links.Incoming[i].ReadName(), Check: true})
		}
		for i := range t.Links.TableIncoming {
			for _, rn := range t.Links.TableIncoming[i].ReadNames() {
				reads = append(reads, Read{ObjectType: "TABLE", ReadName: rn, Check: true})
			}
		}
	}
	return reads
}
