package syntax

import (
	"fmt"
	"maps"
)

// WalkAction tells Walk how to proceed after visiting a node.
type WalkAction uint8

const (
	// WalkContinue visits the node's children and continues the walk.
	WalkContinue WalkAction = iota + 1
	// WalkSkip skips the node's children and continues with its siblings.
	WalkSkip
	// WalkStop stops the walk immediately.
	WalkStop
)

// Walk visits n and its descendant statements, queries, table references,
// expressions, and types in pre-order. Nil nodes and nil child pointers are
// skipped. fn controls traversal via WalkContinue, WalkSkip, or WalkStop.
func Walk(n Node, fn func(Node) WalkAction) {
	if n == nil {
		return
	}
	w := walker{fn: fn}
	switch x := n.(type) {
	case Statement:
		w.stmt(x)
	case TableRef:
		w.tableRef(x)
	case Expr:
		w.expr(x)
	case *Type:
		w.typ(x)
	default:
		w.visit(x)
	}
}

type walker struct {
	fn       func(Node) WalkAction
	stopped  bool
	trackCTE bool
	ctes     map[string]bool
}

// QueryRelationVisitor receives every query, table reference, and table
// function reachable from WalkQueryRelations. Returning false stops traversal
// immediately. Nil callbacks allow traversal to continue.
//
//exhaustruct:enforce
type QueryRelationVisitor struct {
	Query     func(q *Query) bool
	Table     func(t *TableName, isCTE bool) bool
	TableFunc func(f *TableFunc) bool
}

// WalkQueryRelations traverses q and all nested queries using Walk's query
// traversal while tracking the unqualified CTE names visible at each point. A
// CTE's body sees only outer CTEs and earlier CTEs in the same WITH clause.
func WalkQueryRelations(q *Query, v QueryRelationVisitor) {
	if q == nil {
		return
	}
	w := walker{trackCTE: true}
	w.fn = func(n Node) WalkAction {
		switch x := n.(type) {
		case *Query:
			if v.Query != nil && !v.Query(x) {
				return WalkStop
			}
		case *TableFunc:
			if v.TableFunc != nil && !v.TableFunc(x) {
				return WalkStop
			}
		case *TableName:
			inCTE := x.Name != nil && x.Name.Schema == nil && x.Name.Name != nil && w.ctes[x.Name.Name.Name]
			if v.Table != nil && !v.Table(x, inCTE) {
				return WalkStop
			}
		}
		return WalkContinue
	}
	w.query(q)
}

func (w *walker) visit(n Node) bool {
	if w.stopped {
		return false
	}
	switch w.fn(n) {
	case WalkContinue:
		return true
	case WalkSkip:
		return false
	case WalkStop:
		w.stopped = true
		return false
	}
	panic("syntax: invalid WalkAction") // caller precondition: fn must return WalkContinue, WalkSkip, or WalkStop
}

func (w *walker) stmt(s Statement) {
	if s == nil || w.stopped {
		return
	}
	switch n := s.(type) {
	case *Query:
		w.query(n)
	case *Insert:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.DeadLetters)
		for _, row := range n.Values {
			w.exprs(row)
		}
		w.query(n.Query)
		if n.OnConflict != nil {
			for _, a := range n.OnConflict.Set {
				w.expr(a.Value)
			}
			w.expr(n.OnConflict.Where)
		}
		w.selectItems(n.Returning)
	case *Update:
		if n == nil || !w.visit(n) {
			return
		}
		for _, a := range n.Set {
			w.expr(a.Value)
		}
		w.expr(n.Where)
		w.order(n.OrderBy, n.OrderSwitch)
		w.expr(n.Limit)
		w.selectItems(n.Returning)
	case *Delete:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.DeadLetters)
		w.expr(n.Where)
		w.order(n.OrderBy, n.OrderSwitch)
		w.expr(n.Limit)
		w.selectItems(n.Returning)
	case *CreateTable:
		if n == nil || !w.visit(n) {
			return
		}
		w.schemaElements(n.SchemaElements)
	case *AlterTable:
		if n == nil || !w.visit(n) {
			return
		}
		w.schemaAlteration(&n.SchemaAlteration)
	case *CreateType:
		if n == nil || !w.visit(n) {
			return
		}
		w.typ(n.Base)
	case *CreateStream:
		if n == nil || !w.visit(n) {
			return
		}
		w.eventDef(n.EventDef)
	case *CreateQueue:
		if n == nil || !w.visit(n) {
			return
		}
		w.eventDef(n.EventDef)
	case *AlterStream:
		if n == nil || !w.visit(n) {
			return
		}
		w.alterEvents(&n.AlterEvents)
	case *AlterQueue:
		if n == nil || !w.visit(n) {
			return
		}
		w.alterEvents(&n.AlterEvents)
	case *Emit:
		if n == nil || !w.visit(n) {
			return
		}
		for _, row := range n.Values {
			w.exprs(row)
		}
		w.expr(n.OrderingKey)
		w.expr(n.Headers)
		if n.Visibility != nil {
			w.expr(n.Visibility.Time)
			w.expr(n.Visibility.Named)
		}
		w.from(n.From)
		w.expr(n.Where)
		w.order(n.OrderBy, n.OrderSwitch)
		w.selectItems(n.Returning)
	case *Cancel:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Receipt)
		w.expr(n.Name)
	case *CreateConsumer:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.StartValue)
		w.settings(n.Settings)
	case *AlterConsumer:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *Settle:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Receipt)
		w.expr(n.Delay)
		w.expr(n.Reason)
	case *Redrive:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.DeadLetters)
		w.expr(n.Where)
		w.expr(n.Limit)
		w.selectItems(n.Returning)
	case *SeekConsumer:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Value)
	case *CreateSchedule:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *AlterSchedule:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *TriggerSchedule:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Time)
		w.selectItems(n.Returning)
	case *FenceTenant:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Replace)
	case *SetAutoIncrement:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Value)
	case *DropOutbox:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Tenant)
	case *KillQuery:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.ID)
	case *KillWatch:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.ID)
	case *JobControl:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.ID)
	case *Explain:
		if n == nil || !w.visit(n) {
			return
		}
		w.stmt(n.Statement)
	case *StartJob:
		if n == nil || !w.visit(n) {
			return
		}
		w.stmt(n.Statement)
	case *DropTable:
		if n != nil {
			w.visit(n)
		}
	case *DropType:
		if n != nil {
			w.visit(n)
		}
	case *TruncateTable:
		if n != nil {
			w.visit(n)
		}
	case *PurgeTenant:
		if n != nil {
			w.visit(n)
		}
	case *UnfenceTenant:
		if n != nil {
			w.visit(n)
		}
	case *ExtendOn:
		if n != nil {
			w.visit(n)
		}
	case *PauseTarget:
		if n != nil {
			w.visit(n)
		}
	case *ResumeTarget:
		if n != nil {
			w.visit(n)
		}
	case *PauseOutbox:
		if n != nil {
			w.visit(n)
		}
	case *PauseBackground:
		if n != nil {
			w.visit(n)
		}
	case *DropSchedule:
		if n != nil {
			w.visit(n)
		}
	case *CreateSchema:
		if n != nil {
			w.visit(n)
		}
	case *DropSchema:
		if n != nil {
			w.visit(n)
		}
	case *DropStream:
		if n != nil {
			w.visit(n)
		}
	case *DropQueue:
		if n != nil {
			w.visit(n)
		}
	case *TruncateStream:
		if n != nil {
			w.visit(n)
		}
	case *TruncateQueue:
		if n != nil {
			w.visit(n)
		}
	case *DropConsumer:
		if n != nil {
			w.visit(n)
		}
	case *CreateRole:
		if n != nil {
			w.visit(n)
		}
	case *DropRole:
		if n != nil {
			w.visit(n)
		}
	case *Grant:
		if n != nil {
			w.visit(n)
		}
	case *Revoke:
		if n != nil {
			w.visit(n)
		}
	case *CreateToken:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *AlterToken:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *DropToken:
		if n != nil {
			w.visit(n)
		}
	case *CreateTokenIssuer:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *AlterTokenIssuer:
		if n == nil || !w.visit(n) {
			return
		}
		w.settings(n.Settings)
	case *DropTokenIssuer:
		if n != nil {
			w.visit(n)
		}
	case *Unparsed:
		if n != nil {
			w.visit(n)
		}
	default:
		panic(fmt.Sprintf("syntax: Walk: unexpected statement type %T", s)) // unreachable: Statement is sealed to the cases above
	}
}

func (w *walker) query(q *Query) {
	if q == nil || w.stopped || !w.visit(q) {
		return
	}
	prevCTEs := w.ctes
	if w.trackCTE && len(q.With) > 0 {
		next := maps.Clone(prevCTEs)
		if next == nil {
			next = make(map[string]bool, len(q.With))
		}
		for _, cte := range q.With {
			if cte == nil {
				continue
			}
			w.ctes = next
			w.query(cte.Query)
			if cte.Name != nil {
				next[cte.Name.Name] = true
			}
		}
		w.ctes = next
	} else {
		for _, cte := range q.With {
			w.query(cte.Query)
		}
	}
	for _, sel := range q.Selects {
		if sel == nil {
			continue
		}
		w.selectItems(sel.Items)
		w.from(sel.From)
		w.expr(sel.Where)
		w.exprs(sel.GroupBy)
		if sel.Fill != nil {
			w.expr(sel.Fill.From)
			w.expr(sel.Fill.To)
			w.expr(sel.Fill.Step)
			w.expr(sel.Fill.TimeZone)
		}
		w.expr(sel.Having)
	}
	w.order(q.OrderBy, q.OrderSwitch)
	w.expr(q.Limit)
	w.ctes = prevCTEs
}

func (w *walker) selectItems(items []*SelectItem) {
	for _, it := range items {
		if w.stopped {
			return
		}
		w.expr(it.Expr)
	}
}

func (w *walker) order(items []*OrderItem, sw *OrderSwitch) {
	for _, it := range items {
		if w.stopped {
			return
		}
		w.expr(it.Expr)
	}
	if sw != nil && !w.stopped {
		w.expr(sw.Param)
		w.expr(sw.Default)
		for _, br := range sw.Branches {
			if w.stopped {
				return
			}
			w.expr(br.Label)
			for _, it := range br.OrderBy {
				if w.stopped {
					return
				}
				w.expr(it.Expr)
			}
		}
	}
}

func (w *walker) from(f *From) {
	if f == nil || w.stopped {
		return
	}
	w.tableRef(f.First)
	if f.Unnest != nil {
		w.tableRef(f.Unnest)
	}
}

func (w *walker) tableRef(ref TableRef) {
	if ref == nil || w.stopped {
		return
	}
	switch n := ref.(type) {
	case *TableName:
		if n != nil {
			w.visit(n)
		}
	case *TableFunc:
		if n == nil || !w.visit(n) {
			return
		}
		w.exprs(n.Args)
		for _, col := range n.Columns {
			w.typ(col.Type)
		}
	default:
		panic(fmt.Sprintf("syntax: Walk: unexpected table ref type %T", ref)) // unreachable: TableRef is sealed to TableName and TableFunc
	}
}

func (w *walker) schemaElements(se SchemaElements) {
	for _, c := range se.Columns {
		w.columnDef(c)
	}
	for _, c := range se.Constraints {
		w.expr(c.Check)
	}
	for _, ttl := range se.InTupleTTLs {
		w.expr(ttl.Expr)
	}
	for _, h := range se.OnDeleteEmits {
		w.onDeleteEmit(h)
	}
}

func (w *walker) onDeleteEmit(d *OnDeleteEmitDef) {
	if d == nil || w.stopped {
		return
	}
	for _, v := range d.Values {
		w.expr(v.Expr)
	}
	if v, ok := d.OrderingKey.Get(); ok {
		w.expr(v.Expr)
	}
	if v, ok := d.Headers.Get(); ok {
		w.expr(v.Expr)
	}
	if v, ok := d.Where.Get(); ok {
		w.expr(v.Expr)
	}
}

func (w *walker) columnDef(c *ColumnDef) {
	if c == nil || w.stopped {
		return
	}
	w.typ(c.Type)
	w.expr(c.Default)
	w.expr(c.Generated)
	w.expr(c.TTL)
	w.expr(c.TTLSet)
}

func (w *walker) schemaAlteration(a *SchemaAlteration) {
	if a == nil || w.stopped {
		return
	}
	w.columnDef(a.ColumnDef)
	if a.Constraint != nil {
		w.expr(a.Constraint.Check)
	}
	w.typ(a.Type)
	w.expr(a.Default)
	w.expr(a.TTL)
	w.expr(a.TTLSet)
	w.onDeleteEmit(a.OnDelete)
}

func (w *walker) eventDef(d EventDef) {
	w.schemaElements(d.SchemaElements)
	w.settings(d.Settings)
}

func (w *walker) alterEvents(a *AlterEvents) {
	w.settings(a.Settings)
	w.schemaAlteration(a.Alter)
}

func (w *walker) settings(ss []*Setting) {
	for _, s := range ss {
		if w.stopped {
			return
		}
		w.expr(s.Value)
	}
}

func (w *walker) exprs(xs []Expr) {
	for _, x := range xs {
		if w.stopped {
			return
		}
		w.expr(x)
	}
}

func (w *walker) expr(e Expr) {
	if e == nil || w.stopped {
		return
	}
	switch n := e.(type) {
	case *Literal:
		if n != nil {
			w.visit(n)
		}
	case *TypedLiteral:
		if n != nil {
			w.visit(n)
		}
	case *Param:
		if n != nil {
			w.visit(n)
		}
	case *ColumnRef:
		if n != nil {
			w.visit(n)
		}
	case *Unary:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.X)
	case *Binary:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.L)
		w.expr(n.R)
	case *Chain:
		if n == nil || !w.visit(n) {
			return
		}
		w.exprs(n.Terms)
	case *Fold:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.First)
		for _, st := range n.Steps {
			w.expr(st.Y)
		}
	case *IsNull:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.X)
	case *Between:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.X)
		w.expr(n.Low)
		w.expr(n.High)
	case *In:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.X)
		w.exprs(n.List)
		w.query(n.Query)
	case *Tuple:
		if n == nil || !w.visit(n) {
			return
		}
		w.exprs(n.Elems)
	case *Like:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.X)
		w.expr(n.Pattern)
		w.expr(n.Escape)
	case *Case:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Operand)
		for _, wh := range n.Whens {
			w.expr(wh.Cond)
			w.expr(wh.Then)
		}
		w.expr(n.Else)
	case *Cast:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.X)
		w.typ(n.Type)
	case *Call:
		if n == nil || !w.visit(n) {
			return
		}
		w.exprs(n.Args)
		w.expr(n.Filter)
	case *Optional:
		if n == nil || !w.visit(n) {
			return
		}
		w.expr(n.Cond)
	case *Exists:
		if n == nil || !w.visit(n) {
			return
		}
		w.query(n.Query)
	case *Subquery:
		if n == nil || !w.visit(n) {
			return
		}
		w.query(n.Query)
	case *ArrayLit:
		if n == nil || !w.visit(n) {
			return
		}
		w.exprs(n.Elems)
	case *ArrayQuery:
		if n == nil || !w.visit(n) {
			return
		}
		w.query(n.Query)
	case *StructLit:
		if n == nil || !w.visit(n) {
			return
		}
		for _, f := range n.Fields {
			w.expr(f.X)
		}
	case *MapLit:
		if n == nil || !w.visit(n) {
			return
		}
		w.exprs(n.Keys)
		w.exprs(n.Values)
	default:
		panic(fmt.Sprintf("syntax: Walk: unexpected expression type %T", e)) // unreachable: Expr is sealed to the cases above
	}
}

func (w *walker) typ(t *Type) {
	if t == nil || w.stopped || !w.visit(t) {
		return
	}
	w.typ(t.Elem)
	w.typ(t.Key)
	for _, f := range t.Fields {
		w.typ(f.Type)
	}
}
