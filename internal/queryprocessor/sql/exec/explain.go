package exec

import (
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// explainColumns are the columns of the rows of EXPLAIN.
var explainColumns = bind.ListColumns(systemviews.ExplainColumns())

// explain returns the rows of the plan p of EXPLAIN in tx: a row for each
// read of the statement of p, in the order of the reads. The statement
// does not run, so EXPLAIN reads no row and no event, and its transaction
// records no read of a key or a range. It uses the definition of each
// table and each Stream that the statement uses, as the statement would:
// EXPLAIN shows them, so a transaction that wrote conflicts when another
// drops one of them before its commit. It holds the rows of its result in
// the account acct, as a SELECT does.
func explain(tx SchemaUseRecorder, acct *account.Statement, p *plan.Explain) (Result, error) {
	useTables(tx, p.Of)
	switch of := p.Of.(type) {
	case *plan.Insert:
		tx.UseTable(of.Table.Def.ID, of.Table.Schema, of.Table.Object, of.Table.NameIdent)
	case *plan.TruncateTable:
		tx.UseTable(of.Table.Def.ID, of.Table.Schema, of.Table.Object, of.Table.NameIdent)
	case *plan.SetAutoIncrement:
		tx.UseTable(of.Table.Def.ID, of.Table.Schema, of.Table.Object, of.Table.NameIdent)
	case *plan.Emit:
		useEvents(tx, of.Stream)
	case *plan.EmitEvent:
		tx.UseEvent(of.Event.ID, of.Event.Schema, of.Event.Object, of.Event.NameIdent)
	case *plan.TruncateEvent:
		tx.UseEvent(of.Event.ID, of.Event.Schema, of.Event.Object, of.Event.NameIdent)
	case *plan.Cancel:
		useTarget(tx, of.Target)
	case *plan.TriggerSchedule:
		tx.UseSchedule(of.Schedule.ID, of.Schedule.Schema, of.Schedule.Object, of.Schedule.NameIdent)
	case *plan.TruncateStream:
		useEvents(tx, of.Stream)
	case *plan.TruncateQueue:
		tx.UseQueue(of.ID, of.Schema, of.Object, of.NameIdent)
	}
	res := collected{acct: acct, rows: [][]types.Value{}}
	for _, r := range plan.Reads(p.Of) {
		cols := make([]types.Value, len(r.RangeColumns))
		for i, c := range r.RangeColumns {
			cols[i] = types.StringValue(c)
		}
		err := res.Row(systemviews.ExplainRow[types.Value]{
			ObjectType:   types.StringValue(r.ObjectType),
			SchemaName:   types.StringValue(r.Schema),
			ObjectName:   types.StringValue(r.Object),
			KeyType:      orNull(r.KeyType),
			KeyName:      orNull(r.KeyName),
			RangeColumns: types.ArrayValue(cols),
			Path:         orNull(r.Path),
			Optional:     types.BoolValue(r.Optional),
			ReadScope:    types.StringValue(r.ReadScope()),
			SortBranch:   orNull(r.SortBranch),
			KeyOrdered:   keyOrdered(r.Order),
		}.Values())
		if err != nil {
			return Result{}, err
		}
	}
	n := uint64(len(res.rows))
	return Result{MatchedCount: opt.Some(n), Columns: explainColumns, Rows: res.rows}, nil
}

// keyOrdered returns the value of the column key_ordered of a read with the
// order o: NULL for a read that gives no page.
func keyOrdered(o plan.PageOrder) types.Value {
	switch o {
	case plan.NotPaged:
		return types.Null()
	case plan.KeyOrderedPage:
		return types.BoolValue(true)
	case plan.HeapPage:
		return types.BoolValue(false)
	}
	return types.Null()
}

// orNull returns s as a STRING value, or NULL when s is empty.
func orNull(s string) types.Value {
	if s == "" {
		return types.Null()
	}
	return types.StringValue(s)
}
