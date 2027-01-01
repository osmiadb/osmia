package catalog

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// LinkedTableColumnRef records one link hop and optional target column ID
// referenced by a row or column TTL expression. TargetColumn is absent for an
// intermediate hop and non-zero when present.
type LinkedTableColumnRef struct {
	OwnerTable   ObjectID
	Link         LinkID
	TargetTable  ObjectID
	TargetColumn opt.Val[ColumnID]
}

// TableTTLSpec is the row-level TTL specification of a Table.
type TableTTLSpec struct {
	Expr                Expression
	ReferencedColumnIDs []ColumnID
	LinkedRefs          []LinkedTableColumnRef
}

// ColumnTTLSpec is the column-level TTL specification of a Column.
type ColumnTTLSpec struct {
	Expr                Expression
	SetExpr             Expression
	ReferencedColumnIDs []ColumnID
	LinkedRefs          []LinkedTableColumnRef
}

// DMLSlotReservation records an active Meta-owned DML job slot reservation on
// a Table descriptor.
type DMLSlotReservation struct {
	JobID   ids.JobID
	StopSeq uint64
	Paused  bool
}

// HasTTLLinkedRef reports whether any LinkedTableColumnRef in t's row TTL or
// any column TTL satisfies pred.
func (t *Table) HasTTLLinkedRef(pred func(LinkedTableColumnRef) bool) bool {
	if spec, ok := t.RowTTL.Get(); ok && slices.ContainsFunc(spec.LinkedRefs, pred) {
		return true
	}
	for _, c := range t.Columns {
		if spec, ok := c.TTL.Get(); ok && slices.ContainsFunc(spec.LinkedRefs, pred) {
			return true
		}
	}
	return false
}

// WalkIncomingTables visits every table reachable from root (excluding root
// itself) by walking IncomingTableLinks backwards through KindTable edges.
// lookup loads each child table definition by its ObjectID. If visit returns
// false or a non-nil error, the walk stops immediately and returns that error.
func WalkIncomingTables(root *Table, lookup func(ObjectID) (*Table, error), visit func(IncomingTableLink, *Table) (bool, error)) error {
	if len(root.IncomingTableLinks) == 0 {
		return nil
	}
	visited := map[ObjectID]bool{root.ID: true}
	queue := []*Table{root}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, in := range cur.IncomingTableLinks {
			if in.ChildKind != KindTable || visited[in.Table] {
				continue
			}
			visited[in.Table] = true
			child, err := lookup(in.Table)
			if err != nil {
				return err
			}
			cont, err := visit(in, child)
			if err != nil || !cont {
				return err
			}
			queue = append(queue, child)
		}
	}
	return nil
}

func fixTTLTableIDs(t *Table, id ObjectID) {
	if spec, ok := t.RowTTL.Get(); ok {
		for i := range spec.LinkedRefs {
			if spec.LinkedRefs[i].OwnerTable == 0 {
				spec.LinkedRefs[i].OwnerTable = id
			}
			if spec.LinkedRefs[i].TargetTable == 0 {
				spec.LinkedRefs[i].TargetTable = id
			}
		}
		t.RowTTL = opt.Some(spec)
	}
	for ci := range t.Columns {
		spec, ok := t.Columns[ci].TTL.Get()
		if !ok {
			continue
		}
		for i := range spec.LinkedRefs {
			if spec.LinkedRefs[i].OwnerTable == 0 {
				spec.LinkedRefs[i].OwnerTable = id
			}
			if spec.LinkedRefs[i].TargetTable == 0 {
				spec.LinkedRefs[i].TargetTable = id
			}
		}
		t.Columns[ci].TTL = opt.Some(spec)
	}
}

func cloneTableTTL(src opt.Val[TableTTLSpec]) opt.Val[TableTTLSpec] {
	v, ok := src.Get()
	if !ok {
		return opt.None[TableTTLSpec]()
	}
	v.ReferencedColumnIDs = slices.Clone(v.ReferencedColumnIDs)
	v.LinkedRefs = slices.Clone(v.LinkedRefs)
	return opt.Some(v)
}

func cloneColumnTTL(src opt.Val[ColumnTTLSpec]) opt.Val[ColumnTTLSpec] {
	v, ok := src.Get()
	if !ok {
		return opt.None[ColumnTTLSpec]()
	}
	v.ReferencedColumnIDs = slices.Clone(v.ReferencedColumnIDs)
	v.LinkedRefs = slices.Clone(v.LinkedRefs)
	return opt.Some(v)
}

func (t *Table) validateTTL() error {
	if spec, ok := t.RowTTL.Get(); ok {
		if err := t.validateTTLExpr("row TTL", spec.Expr, spec.ReferencedColumnIDs, spec.LinkedRefs); err != nil {
			return err
		}
	}
	for _, c := range t.Columns {
		if spec, ok := c.TTL.Get(); ok {
			what := fmt.Sprintf("column %q TTL", c.Name)
			if err := t.validateTTLExpr(what, spec.Expr, spec.ReferencedColumnIDs, spec.LinkedRefs); err != nil {
				return err
			}
			if spec.SetExpr.SQL == "" {
				return fmt.Errorf("the table %d %s has an empty SET expression", t.ID, what)
			}
		}
	}
	if res, ok := t.DMLReservation.Get(); ok {
		if res.JobID.IsZero() {
			return fmt.Errorf("the table %d has a DML slot reservation with zero job ID", t.ID)
		}
	}
	return nil
}

func (t *Table) validateTTLExpr(what string, expr Expression, refCols []ColumnID, linked []LinkedTableColumnRef) error {
	if expr.SQL == "" {
		return fmt.Errorf("the table %d %s has an empty expiration expression", t.ID, what)
	}
	if err := t.checkRefColumns(fmt.Sprintf("the table %d %s", t.ID, what), refCols); err != nil {
		return err
	}
	for i, r := range linked {
		if r.OwnerTable == 0 || r.Link == 0 || r.TargetTable == 0 {
			return fmt.Errorf("the table %d %s linked ref %d has a zero owner table, link, or target table ID", t.ID, what, i)
		}
		if colID, ok := r.TargetColumn.Get(); ok && colID == 0 {
			return fmt.Errorf("the table %d %s linked ref %d has target column ID 0", t.ID, what, i)
		}
	}
	return nil
}

func (t *Table) checkRefColumns(what string, refCols []ColumnID) error {
	for i, id := range refCols {
		if _, found := t.ColumnIndex(id); !found {
			return fmt.Errorf("%s references missing column ID %d", what, id)
		}
		if slices.Contains(refCols[:i], id) {
			return fmt.Errorf("%s references column ID %d twice", what, id)
		}
	}
	return nil
}

func linkedRefMessages(refs []LinkedTableColumnRef) []*internalv1.LinkedTableColumnRef {
	if len(refs) == 0 {
		return nil
	}
	out := make([]*internalv1.LinkedTableColumnRef, len(refs))
	for i, r := range refs {
		var targetCol *uint32
		if colID, ok := r.TargetColumn.Get(); ok {
			targetCol = new(uint32(colID))
		}
		out[i] = &internalv1.LinkedTableColumnRef{
			OwnerTableId:   uint64(r.OwnerTable),
			LinkId:         uint32(r.Link),
			TargetTableId:  uint64(r.TargetTable),
			TargetColumnId: targetCol,
		}
	}
	return out
}

func linkedRefsOf(msgs []*internalv1.LinkedTableColumnRef) ([]LinkedTableColumnRef, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]LinkedTableColumnRef, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return nil, fmt.Errorf("linked ref %d is nil", i)
		}
		var targetCol opt.Val[ColumnID]
		if m.TargetColumnId != nil {
			colID := ColumnID(*m.TargetColumnId)
			if colID == 0 {
				return nil, fmt.Errorf("linked ref %d has target column ID 0", i)
			}
			targetCol = opt.Some(colID)
		}
		out[i] = LinkedTableColumnRef{
			OwnerTable:   ObjectID(m.GetOwnerTableId()),
			Link:         LinkID(m.GetLinkId()),
			TargetTable:  ObjectID(m.GetTargetTableId()),
			TargetColumn: targetCol,
		}
	}
	return out, nil
}

func tableTTLMessage(src opt.Val[TableTTLSpec]) *internalv1.TableTtlSpec {
	v, ok := src.Get()
	if !ok {
		return nil
	}
	return &internalv1.TableTtlSpec{
		Expr:                expressionMessage(&v.Expr),
		ReferencedColumnIds: columnIDs(v.ReferencedColumnIDs),
		LinkedRefs:          linkedRefMessages(v.LinkedRefs),
	}
}

func tableTTLOf(msg *internalv1.TableTtlSpec) (opt.Val[TableTTLSpec], error) {
	if msg == nil {
		return opt.None[TableTTLSpec](), nil
	}
	linked, err := linkedRefsOf(msg.GetLinkedRefs())
	if err != nil {
		return opt.None[TableTTLSpec](), fmt.Errorf("row TTL: %w", err)
	}
	var expr Expression
	if x := expression(msg.GetExpr()); x != nil {
		expr = *x
	}
	return opt.Some(TableTTLSpec{
		Expr:                expr,
		ReferencedColumnIDs: columnIDsOf(msg.GetReferencedColumnIds()),
		LinkedRefs:          linked,
	}), nil
}

func columnTTLMessage(src opt.Val[ColumnTTLSpec]) *internalv1.ColumnTtlSpec {
	v, ok := src.Get()
	if !ok {
		return nil
	}
	return &internalv1.ColumnTtlSpec{
		Expr:                expressionMessage(&v.Expr),
		SetExpr:             expressionMessage(&v.SetExpr),
		ReferencedColumnIds: columnIDs(v.ReferencedColumnIDs),
		LinkedRefs:          linkedRefMessages(v.LinkedRefs),
	}
}

func columnTTLOf(msg *internalv1.ColumnTtlSpec) (opt.Val[ColumnTTLSpec], error) {
	if msg == nil {
		return opt.None[ColumnTTLSpec](), nil
	}
	linked, err := linkedRefsOf(msg.GetLinkedRefs())
	if err != nil {
		return opt.None[ColumnTTLSpec](), fmt.Errorf("column TTL: %w", err)
	}
	var expr, setExpr Expression
	if x := expression(msg.GetExpr()); x != nil {
		expr = *x
	}
	if x := expression(msg.GetSetExpr()); x != nil {
		setExpr = *x
	}
	return opt.Some(ColumnTTLSpec{
		Expr:                expr,
		SetExpr:             setExpr,
		ReferencedColumnIDs: columnIDsOf(msg.GetReferencedColumnIds()),
		LinkedRefs:          linked,
	}), nil
}

func dmlReservationMessage(src opt.Val[DMLSlotReservation]) *internalv1.DmlSlotReservation {
	v, ok := src.Get()
	if !ok {
		return nil
	}
	idBytes := v.JobID.Bytes()
	return &internalv1.DmlSlotReservation{
		JobId:   idBytes[:],
		StopSeq: v.StopSeq,
		Paused:  v.Paused,
	}
}

func dmlReservationOf(msg *internalv1.DmlSlotReservation) (opt.Val[DMLSlotReservation], error) {
	if msg == nil {
		return opt.None[DMLSlotReservation](), nil
	}
	jid, err := ids.JobIDFromBytes(msg.GetJobId())
	if err != nil {
		return opt.None[DMLSlotReservation](), fmt.Errorf("DML slot reservation: %w", err)
	}
	return opt.Some(DMLSlotReservation{
		JobID:   jid,
		StopSeq: msg.GetStopSeq(),
		Paused:  msg.GetPaused(),
	}), nil
}
