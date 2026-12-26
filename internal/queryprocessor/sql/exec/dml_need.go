package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func readNeed(s *plan.Scan, env *bind.Env) codec.Need {
	return codec.NeedOfPositions(len(s.Table.Def.Columns), s.ReadColumnsIn(env))
}

func addWriteOldMeta(nb *codec.NeedBuilder, t codec.Table) {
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

func addDeleteHookReads(nb *codec.NeedBuilder, def *catalog.Table, hooks []bind.DeleteHook) {
	for _, h := range hooks {
		for _, cid := range h.SourceReads {
			if pos, ok := def.ColumnIndex(cid); ok {
				nb.Value(int(pos))
			}
		}
	}
}

func updateNeed(p *plan.Update, set []int, t codec.Table, env *bind.Env) codec.Need {
	cols := p.Scan.ReadColumnsIn(env)
	if cols == nil {
		return codec.Every()
	}
	nb := codec.NewNeed(len(t.Def.Columns)).Values(cols)
	addWriteOldMeta(nb, t)
	addDeleteHookReads(nb, t.Def, p.Scan.Table.DeleteHooks)
	for _, i := range set {
		nb.Compare(p.Targets[i])
	}
	for _, g := range p.Generated {
		nb.Compare(g.Pos)
	}
	return nb.Build()
}

func deleteNeed(p *plan.Delete, t codec.Table, env *bind.Env) codec.Need {
	cols := p.Scan.ReadColumnsIn(env)
	if cols == nil {
		return codec.Every()
	}
	nb := codec.NewNeed(len(t.Def.Columns)).Values(cols)
	addWriteOldMeta(nb, t)
	addDeleteHookReads(nb, t.Def, p.Scan.Table.DeleteHooks)
	return nb.Build()
}

func upsertOldNeed(p *plan.Insert, used []int, t codec.Table, env *bind.Env) codec.Need {
	if p.Table.Reads == nil {
		return codec.Every()
	}
	cols := p.Table.Reads.Positions()
	omits := func(pos int) bool {
		return p.Table.Reads.Omits(pos, func(item bind.OptionalID) bool { return env.Omitted.Omitted(item) })
	}
	if slices.ContainsFunc(cols, omits) {
		cols = slices.DeleteFunc(slices.Clone(cols), omits)
	}
	nb := codec.NewNeed(len(t.Def.Columns)).Values(cols)
	addWriteOldMeta(nb, t)
	addDeleteHookReads(nb, t.Def, p.Table.DeleteHooks)
	for _, i := range used {
		nb.Compare(p.OnConflict.Update.Targets[i])
	}
	for _, g := range p.Generated {
		nb.Compare(g.Pos)
	}
	return nb.Build()
}

func encodeRowOmitFrom(t codec.Table, old codec.KVRow, row []types.Value, written []bool, generated []bind.ColumnExpr, omit []catalog.ColumnID, env *bind.Env) (codec.Row, error) {
	for _, g := range generated {
		v, err := g.Value.Eval(row, env)
		if err != nil {
			return codec.Row{}, err
		}
		row[g.Pos] = v
		written[g.Pos] = true
	}
	return codec.EncodeFrom(t, old, row, written, omit)
}

// samePublicStoredRow reports whether every StagePublic column of cols holds
// identical canonical stored values in old and next. Columns copied verbatim
// (or kept absent) from old by EncodeFrom are skipped without touching types.
func samePublicStoredRow(old codec.KVRow, next codec.Row, cols []catalog.Column) bool {
	oldValues := old.Values()
	for i, col := range cols {
		if col.Stage != catalog.StagePublic || next.KeptFromOld(i) {
			continue
		}
		if !types.SameStoredValue(oldValues[i], next.Values[i]) {
			return false
		}
	}
	return true
}
