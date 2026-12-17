package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// checkReads returns the reads of the checks of the links of the plan p, a
// statement that writes a table: for each link that the statement writes,
// the read of the key of the row of its target, and, for each link that
// points to the table and whose key the statement can take away from a row,
// the read of the rows that point to that key. A DELETE takes away every
// key of the rows that it removes. An UPDATE and DO UPDATE do not change the
// primary key, and take away the key of a UNIQUE constraint whose columns
// they write, or whose generated columns they compute again. A check reads
// whatever the rows are, so the reads depend only on the statement.
func checkReads(p Plan) []Read {
	var t catalog.TableRef
	var removes bool
	var updateTargets, written []int
	switch p := p.(type) {
	case *Insert:
		t = p.Table.TableRef
		if p.OnConflict != nil && p.OnConflict.Update != nil {
			written = WrittenByConflictUpdate(p)
		}
	case *Update:
		t = p.Scan.Table.TableRef
		updateTargets = p.Targets
		written = WrittenByUpdate(p)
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
	}
	for i := range t.Links.TableIncoming {
		in := &t.Links.TableIncoming[i]
		if !removes && !in.Touches(written) {
			continue
		}
		for _, rn := range in.ReadNames() {
			reads = append(reads, Read{ReadName: rn, Check: true})
		}
	}
	return reads
}

// WrittenByUpdate returns the positions of the columns whose values the
// UPDATE p can change: the columns of SET and the generated columns.
func WrittenByUpdate(p *Update) []int {
	out := slices.Clone(p.Targets)
	for _, g := range p.Generated {
		out = append(out, g.Pos)
	}
	return out
}

// WrittenByConflictUpdate returns the positions of the columns whose values
// DO UPDATE of the INSERT p can change: the columns of its SET and the
// generated columns.
func WrittenByConflictUpdate(p *Insert) []int {
	out := slices.Clone(p.OnConflict.Update.Targets)
	for _, g := range p.Generated {
		out = append(out, g.Pos)
	}
	return out
}
