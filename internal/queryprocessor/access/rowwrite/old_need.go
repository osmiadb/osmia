package rowwrite

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
)

// AddWriteOldColumns marks in nb every column of t that rowwrite reads from
// the old row when applying or rebuilding a write: unique constraints,
// secondary indexes, outgoing links, and incoming table links.
func AddWriteOldColumns(nb *codec.NeedBuilder, t codec.Table) {
	def := t.Def
	for _, u := range def.Uniques {
		for _, cid := range u.Columns {
			if pos, ok := def.ColumnIndex(cid); ok {
				nb.Value(int(pos))
			}
		}
	}
	for _, ix := range def.Indexes {
		if pos, ok := def.ColumnIndex(ix.Column); ok {
			nb.Value(int(pos))
		}
	}
	for _, l := range def.Links {
		for _, cid := range l.Columns {
			if pos, ok := def.ColumnIndex(cid); ok {
				nb.Value(int(pos))
			}
		}
	}
	for _, l := range def.IncomingTableLinks {
		if positions, ok := def.KeyPositions(l.TargetUnique); ok {
			for _, pos := range positions {
				nb.Value(int(pos))
			}
		}
	}
	if t.Links != nil {
		for i := range t.Links.TableTargets {
			nb.Values(t.Links.TableTargets[i].Columns)
		}
		for i := range t.Links.TableIncoming {
			nb.Values(t.Links.TableIncoming[i].Key)
		}
	}
}
