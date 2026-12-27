package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func readNeed(s *plan.Scan, env *bind.Env) codec.Need {
	if s.Table.Reads == nil {
		return codec.Every()
	}
	cols := s.ReadColumnsIn(env)
	if len(cols) == 0 {
		return codec.None()
	}
	return codec.NewNeed(len(s.Table.Def.Columns)).Values(cols).Build()
}

func addDeleteHookReads(nb *codec.NeedBuilder, def *catalog.Table, hooks []bind.DeleteHook) {
	for _, h := range hooks {
		if tf, ok := h.TenantFill.Get(); ok {
			nb.Value(int(tf.Src))
		}
		for _, cid := range h.SourceReads {
			if pos, ok := def.ColumnIndex(cid); ok {
				nb.Value(int(pos))
			}
		}
	}
}

func updateNeed(p *plan.Update, set []int, t codec.Table, env *bind.Env) codec.Need {
	if p.Scan.Table.Reads == nil {
		return codec.Every()
	}
	cols := p.Scan.ReadColumnsIn(env)
	nb := codec.NewNeed(len(t.Def.Columns)).Values(cols)
	rowwrite.AddWriteOldColumns(nb, t)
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
	if p.Scan.Table.Reads == nil {
		return codec.Every()
	}
	cols := p.Scan.ReadColumnsIn(env)
	nb := codec.NewNeed(len(t.Def.Columns)).Values(cols)
	rowwrite.AddWriteOldColumns(nb, t)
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
	rowwrite.AddWriteOldColumns(nb, t)
	addDeleteHookReads(nb, t.Def, p.Table.DeleteHooks)
	for _, i := range used {
		nb.Compare(p.OnConflict.Update.Targets[i])
	}
	for _, g := range p.Generated {
		nb.Compare(g.Pos)
	}
	return nb.Build()
}

func encodeRowOmitFrom(t codec.Table, old codec.KVRow, row []types.Value, written []bool, generated []bind.ColumnExpr, omit []catalog.ColumnID, env *bind.Env, look codec.Lookup) (codec.Row, error) {
	for _, g := range generated {
		v, err := g.Value.Eval(row, env)
		if err != nil {
			return codec.Row{}, err
		}
		row[g.Pos] = v
		written[g.Pos] = true
	}
	return codec.EncodeFrom(t, old, row, written, omit, look)
}

// samePublicStoredRow reports whether every StagePublic column of cols holds
// identical canonical stored values in old and next. Columns copied verbatim
// (or kept absent) from old by EncodeFrom are skipped without touching types.
// Marked columns compare length and SHA-256 without loading the old cell,
// reading it once only when raw bytes differ on a column with dropped struct
// fields.
func samePublicStoredRow(old codec.KVRow, next codec.Row, cols []catalog.Column, look codec.Lookup) (bool, error) {
	for i, col := range cols {
		if col.Stage != catalog.StagePublic || next.KeptFromOld(i) {
			continue
		}
		same, err := codec.SameStoredColumn(old, next, i, look)
		if err != nil {
			return false, err
		}
		if !same {
			return false, nil
		}
	}
	return true, nil
}
