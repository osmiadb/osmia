package catalog

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// MaxOnDeleteEmits is the maximum number of ON DELETE EMIT INTO hooks
// permitted on one table.
const MaxOnDeleteEmits = 64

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

// EmitTarget is the sealed target object of an ON DELETE EMIT INTO hook.
// Only a Stream or a Queue may be a target.
type EmitTarget interface {
	emitTarget()
}

// StreamTarget targets a Stream by its object ID.
type StreamTarget struct {
	ID ObjectID
}

func (StreamTarget) emitTarget() {}

// QueueTarget targets a Queue by its object ID.
type QueueTarget struct {
	ID ObjectID
}

func (QueueTarget) emitTarget() {}

// OnDeleteEmit is an ID-only ON DELETE EMIT INTO hook attached to a Table.
// Schema, table, target, and column names are resolved via Reader.
type OnDeleteEmit struct {
	ID                  ids.DeleteHookID
	Name                string
	SystemNamed         bool
	Target              EmitTarget
	TargetColumnIDs     []ColumnID
	Values              []Expression
	OrderingKey         opt.Val[Expression]
	Headers             opt.Val[Expression]
	Where               opt.Val[Expression]
	ReferencedColumnIDs []ColumnID
	Stage               SchemaStage
}

// IncomingDeleteHook is an ID-only reference to an ON DELETE EMIT INTO hook
// targeting a Stream or Queue.
type IncomingDeleteHook struct {
	Table ObjectID
	Hook  ids.DeleteHookID
	Stage SchemaStage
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

func cloneOnDeleteEmits(src []OnDeleteEmit) []OnDeleteEmit {
	if len(src) == 0 {
		return nil
	}
	out := slices.Clone(src)
	for i := range out {
		out[i].TargetColumnIDs = slices.Clone(out[i].TargetColumnIDs)
		out[i].Values = slices.Clone(out[i].Values)
		out[i].ReferencedColumnIDs = slices.Clone(out[i].ReferencedColumnIDs)
	}
	return out
}

func compareIncomingDeleteHooks(a, b IncomingDeleteHook) int {
	return cmp.Or(cmp.Compare(a.Table, b.Table), cmp.Compare(a.Hook, b.Hook))
}

// AddOnDeleteEmit assigns the next non-zero DeleteHookID on t, advancing
// t.MaxDeleteHookID monotonically so dropped hook IDs are never reused,
// appends h to t.OnDeleteEmits, and returns the assigned ID. It fails when t
// has already given the highest representable DeleteHookID.
func AddOnDeleteEmit(t *Table, h OnDeleteEmit) (ids.DeleteHookID, error) {
	if t.MaxDeleteHookID == math.MaxUint32 {
		return 0, fmt.Errorf("add the delete hook %q to the table %d: the table has given every delete hook ID up to %d", h.Name, t.ID, t.MaxDeleteHookID)
	}
	t.MaxDeleteHookID++
	h.ID = t.MaxDeleteHookID
	t.OnDeleteEmits = append(t.OnDeleteEmits, h)
	return h.ID, nil
}

// HasOnDeleteEmit reports whether t declares a delete hook with the given name.
func HasOnDeleteEmit(t *Table, name string) bool {
	return slices.ContainsFunc(t.OnDeleteEmits, func(h OnDeleteEmit) bool { return h.Name == name })
}

// GiveDeleteHookName returns the DB-assigned name for an unnamed ON DELETE EMIT
// INTO hook on a table in tableSchema targeting targetName in targetSchema:
// "_<target>_emit" within the same namespace, or
// "_<target_schema>_<target>_emit" across namespaces, with the smallest free
// numeric suffix starting at 1 when the base name is already taken.
func GiveDeleteHookName(tableSchema, targetSchema, targetName string, taken func(string) bool) string {
	base := "_" + targetName + "_emit"
	if tableSchema != targetSchema {
		base = "_" + targetSchema + "_" + targetName + "_emit"
	}
	if !taken(base) {
		return base
	}
	for n := 1; ; n++ {
		if next := base + strconv.Itoa(n); !taken(next) {
			return next
		}
	}
}

// OnDeleteEmitTargetID returns the kind and object ID of target when target is
// a StreamTarget or QueueTarget.
func OnDeleteEmitTargetID(target EmitTarget) (ObjectKind, ObjectID, bool) {
	switch tg := target.(type) {
	case StreamTarget:
		return KindStream, tg.ID, true
	case QueueTarget:
		return KindQueue, tg.ID, true
	case nil:
		return 0, 0, false
	default:
		return 0, 0, false
	}
}

// IncomingDeleteHooksOf returns the IncomingDeleteHooks slice of a *Stream or
// *Queue descriptor.
func IncomingDeleteHooksOf(d Descriptor) ([]IncomingDeleteHook, bool) {
	switch d := d.(type) {
	case *Stream:
		return d.IncomingDeleteHooks, true
	case *Queue:
		return d.IncomingDeleteHooks, true
	default:
		return nil, false
	}
}

// AddIncomingDeleteHook returns a cloned *Stream or *Queue descriptor with h
// inserted in (Table, Hook) order. It returns changed=false when an entry with
// the same (Table, Hook) already exists.
func AddIncomingDeleteHook(d Descriptor, h IncomingDeleteHook) (Descriptor, bool, error) {
	insert := func(hooks []IncomingDeleteHook) ([]IncomingDeleteHook, bool) {
		idx, found := slices.BinarySearchFunc(hooks, h, compareIncomingDeleteHooks)
		if found {
			return hooks, false
		}
		return slices.Insert(slices.Clone(hooks), idx, h), true
	}
	switch d := d.(type) {
	case *Stream:
		next, changed := insert(d.IncomingDeleteHooks)
		if !changed {
			return d, false, nil
		}
		cp := d.Clone()
		cp.IncomingDeleteHooks = next
		return cp, true, nil
	case *Queue:
		next, changed := insert(d.IncomingDeleteHooks)
		if !changed {
			return d, false, nil
		}
		cp := d.Clone()
		cp.IncomingDeleteHooks = next
		return cp, true, nil
	default:
		return nil, false, fmt.Errorf("object %d of kind %s cannot carry incoming delete hooks", d.Object().ID, d.Object().Kind)
	}
}

// RemoveIncomingDeleteHook returns a cloned *Stream or *Queue descriptor with
// (tableID, hookID) removed when present, or (d, false) otherwise.
func RemoveIncomingDeleteHook(d Descriptor, tableID ObjectID, hookID ids.DeleteHookID) (Descriptor, bool) {
	return removeIncomingDeleteHooksMatching(d, func(h IncomingDeleteHook) bool {
		return h.Table == tableID && h.Hook == hookID
	})
}

// SetIncomingDeleteHookStage returns a cloned *Stream or *Queue descriptor
// with the entry matching (tableID, hookID) transitioned from wantStage to
// nextStage. It returns an error when the descriptor cannot carry incoming
// delete hooks, the entry is missing, or its stage differs from wantStage.
func SetIncomingDeleteHookStage(d Descriptor, tableID ObjectID, hookID ids.DeleteHookID, wantStage, nextStage SchemaStage) (Descriptor, error) {
	update := func(hooks []IncomingDeleteHook) ([]IncomingDeleteHook, error) {
		i := slices.IndexFunc(hooks, func(h IncomingDeleteHook) bool {
			return h.Table == tableID && h.Hook == hookID
		})
		if i < 0 {
			return nil, fmt.Errorf("incoming delete hook (%d, %d) not found on %s %d", tableID, hookID, d.Object().Kind, d.Object().ID)
		}
		if hooks[i].Stage != wantStage {
			return nil, fmt.Errorf("incoming delete hook (%d, %d) on %s %d has stage %s, want %s", tableID, hookID, d.Object().Kind, d.Object().ID, hooks[i].Stage, wantStage)
		}
		out := slices.Clone(hooks)
		out[i].Stage = nextStage
		return out, nil
	}
	switch d := d.(type) {
	case *Stream:
		next, err := update(d.IncomingDeleteHooks)
		if err != nil {
			return nil, err
		}
		cp := d.Clone()
		cp.IncomingDeleteHooks = next
		return cp, nil
	case *Queue:
		next, err := update(d.IncomingDeleteHooks)
		if err != nil {
			return nil, err
		}
		cp := d.Clone()
		cp.IncomingDeleteHooks = next
		return cp, nil
	default:
		return nil, fmt.Errorf("object %d of kind %s cannot carry incoming delete hooks", d.Object().ID, d.Object().Kind)
	}
}

// RemoveIncomingDeleteHooksByTable returns a cloned *Stream or *Queue
// descriptor with every incoming delete hook belonging to tableID removed when
// present, or (d, false) otherwise.
func RemoveIncomingDeleteHooksByTable(d Descriptor, tableID ObjectID) (Descriptor, bool) {
	return removeIncomingDeleteHooksMatching(d, func(h IncomingDeleteHook) bool {
		return h.Table == tableID
	})
}

func removeIncomingDeleteHooksMatching(d Descriptor, pred func(IncomingDeleteHook) bool) (Descriptor, bool) {
	switch d := d.(type) {
	case *Stream:
		if !slices.ContainsFunc(d.IncomingDeleteHooks, pred) {
			return d, false
		}
		cp := d.Clone()
		cp.IncomingDeleteHooks = slices.DeleteFunc(cp.IncomingDeleteHooks, pred)
		return cp, true
	case *Queue:
		if !slices.ContainsFunc(d.IncomingDeleteHooks, pred) {
			return d, false
		}
		cp := d.Clone()
		cp.IncomingDeleteHooks = slices.DeleteFunc(cp.IncomingDeleteHooks, pred)
		return cp, true
	default:
		return d, false
	}
}

func (t *Table) validateTTLAndHooks() error {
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
	for i, h := range t.OnDeleteEmits {
		what := fmt.Sprintf("the delete hook %q of the table %d", h.Name, t.ID)
		switch {
		case h.ID == 0 || h.ID > t.MaxDeleteHookID:
			return fmt.Errorf("the table %d has a delete hook with ID %d, which is not from 1 to the highest delete hook ID %d", t.ID, h.ID, t.MaxDeleteHookID)
		case h.Name == "":
			return fmt.Errorf("the delete hook %d of the table %d has no name", h.ID, t.ID)
		case len(h.TargetColumnIDs) != len(h.Values):
			return fmt.Errorf("%s has %d target columns and %d values", what, len(h.TargetColumnIDs), len(h.Values))
		case !h.Stage.Valid():
			return fmt.Errorf("%s has invalid stage %s", what, h.Stage)
		}
		switch tg := h.Target.(type) {
		case StreamTarget:
			if tg.ID == 0 {
				return fmt.Errorf("%s has target ID 0", what)
			}
		case QueueTarget:
			if tg.ID == 0 {
				return fmt.Errorf("%s has target ID 0", what)
			}
		case nil:
			return fmt.Errorf("%s has no target", what)
		default:
			return fmt.Errorf("%s has unsupported target %T", what, h.Target)
		}
		for j, colID := range h.TargetColumnIDs {
			if colID == 0 {
				return fmt.Errorf("%s has target column ID 0", what)
			}
			if slices.Contains(h.TargetColumnIDs[:j], colID) {
				return fmt.Errorf("%s names target column %d twice", what, colID)
			}
			if h.Values[j].SQL == "" {
				return fmt.Errorf("%s has an empty value expression at index %d", what, j)
			}
		}
		for _, optExpr := range []struct {
			name string
			val  opt.Val[Expression]
		}{
			{"ORDERING KEY", h.OrderingKey},
			{"HEADERS", h.Headers},
			{"WHERE", h.Where},
		} {
			if expr, ok := optExpr.val.Get(); ok && expr.SQL == "" {
				return fmt.Errorf("%s has an empty %s expression", what, optExpr.name)
			}
		}
		if err := t.checkRefColumns(what, h.ReferencedColumnIDs); err != nil {
			return err
		}
		for _, prev := range t.OnDeleteEmits[:i] {
			if prev.ID == h.ID {
				return fmt.Errorf("the table %d has two delete hooks with ID %d", t.ID, h.ID)
			}
			if prev.Name == h.Name {
				return fmt.Errorf("the table %d has two delete hooks with name %q", t.ID, h.Name)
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

func validateIncomingDeleteHooks(owner string, hooks []IncomingDeleteHook) error {
	for i, h := range hooks {
		switch {
		case h.Table == 0 || h.Hook == 0:
			return fmt.Errorf("%s has an incoming delete hook with zero table or hook ID", owner)
		case !h.Stage.Valid():
			return fmt.Errorf("%s incoming delete hook (%d, %d) has invalid stage %s", owner, h.Table, h.Hook, h.Stage)
		case i > 0 && compareIncomingDeleteHooks(hooks[i-1], h) >= 0:
			return fmt.Errorf("%s incoming delete hooks are not strictly sorted by (table, hook)", owner)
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

func onDeleteEmitMessages(hooks []OnDeleteEmit) ([]*internalv1.OnDeleteEmitDescriptor, error) {
	if len(hooks) == 0 {
		return nil, nil
	}
	out := make([]*internalv1.OnDeleteEmitDescriptor, len(hooks))
	for i, h := range hooks {
		var tk internalv1.EmitTargetKind
		var tid ObjectID
		switch tg := h.Target.(type) {
		case StreamTarget:
			tk = internalv1.EmitTargetKind_EMIT_TARGET_KIND_STREAM
			tid = tg.ID
		case QueueTarget:
			tk = internalv1.EmitTargetKind_EMIT_TARGET_KIND_QUEUE
			tid = tg.ID
		case nil:
			return nil, fmt.Errorf("delete hook %q has no target", h.Name)
		default:
			return nil, fmt.Errorf("delete hook %q has unsupported target %T", h.Name, h.Target)
		}
		var vals []*internalv1.Expression
		if len(h.Values) > 0 {
			vals = make([]*internalv1.Expression, len(h.Values))
			for j := range h.Values {
				vals[j] = expressionMessage(&h.Values[j])
			}
		}
		var ord, hdr, where *internalv1.Expression
		if x, ok := h.OrderingKey.Get(); ok {
			ord = expressionMessage(&x)
		}
		if x, ok := h.Headers.Get(); ok {
			hdr = expressionMessage(&x)
		}
		if x, ok := h.Where.Get(); ok {
			where = expressionMessage(&x)
		}
		out[i] = &internalv1.OnDeleteEmitDescriptor{
			HookId:              uint32(h.ID),
			Name:                h.Name,
			SystemNamed:         h.SystemNamed,
			TargetKind:          tk,
			TargetId:            uint64(tid),
			TargetColumnIds:     columnIDs(h.TargetColumnIDs),
			Values:              vals,
			OrderingKey:         ord,
			Headers:             hdr,
			Where:               where,
			ReferencedColumnIds: columnIDs(h.ReferencedColumnIDs),
			Stage:               schemaStageMessage(h.Stage),
		}
	}
	return out, nil
}

func onDeleteEmitsOf(msgs []*internalv1.OnDeleteEmitDescriptor) ([]OnDeleteEmit, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]OnDeleteEmit, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return nil, fmt.Errorf("delete hook %d is nil", i)
		}
		stage, err := memberStageOf(m.GetStage(), "delete hook")
		if err != nil {
			return nil, err
		}
		var target EmitTarget
		switch m.GetTargetKind() {
		case internalv1.EmitTargetKind_EMIT_TARGET_KIND_STREAM:
			target = StreamTarget{ID: ObjectID(m.GetTargetId())}
		case internalv1.EmitTargetKind_EMIT_TARGET_KIND_QUEUE:
			target = QueueTarget{ID: ObjectID(m.GetTargetId())}
		case internalv1.EmitTargetKind_EMIT_TARGET_KIND_UNSPECIFIED:
			return nil, fmt.Errorf("delete hook %q has unspecified target kind", m.GetName())
		default:
			return nil, fmt.Errorf("delete hook %q has unknown target kind %d", m.GetName(), int32(m.GetTargetKind()))
		}
		var vals []Expression
		if len(m.GetValues()) > 0 {
			vals = make([]Expression, len(m.GetValues()))
			for j, v := range m.GetValues() {
				if x := expression(v); x != nil {
					vals[j] = *x
				}
			}
		}
		var ord, hdr, where opt.Val[Expression]
		if x := expression(m.GetOrderingKey()); x != nil {
			ord = opt.Some(*x)
		}
		if x := expression(m.GetHeaders()); x != nil {
			hdr = opt.Some(*x)
		}
		if x := expression(m.GetWhere()); x != nil {
			where = opt.Some(*x)
		}
		out[i] = OnDeleteEmit{
			ID:                  ids.DeleteHookID(m.GetHookId()),
			Name:                m.GetName(),
			SystemNamed:         m.GetSystemNamed(),
			Target:              target,
			TargetColumnIDs:     columnIDsOf(m.GetTargetColumnIds()),
			Values:              vals,
			OrderingKey:         ord,
			Headers:             hdr,
			Where:               where,
			ReferencedColumnIDs: columnIDsOf(m.GetReferencedColumnIds()),
			Stage:               stage,
		}
	}
	return out, nil
}

func incomingDeleteHookMessages(hooks []IncomingDeleteHook) []*internalv1.IncomingDeleteHook {
	if len(hooks) == 0 {
		return nil
	}
	out := make([]*internalv1.IncomingDeleteHook, len(hooks))
	for i, h := range hooks {
		out[i] = &internalv1.IncomingDeleteHook{
			TableId: uint64(h.Table),
			HookId:  uint32(h.Hook),
			Stage:   schemaStageMessage(h.Stage),
		}
	}
	return out
}

func incomingDeleteHooksOf(msgs []*internalv1.IncomingDeleteHook) ([]IncomingDeleteHook, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]IncomingDeleteHook, len(msgs))
	for i, m := range msgs {
		if m == nil {
			return nil, fmt.Errorf("incoming delete hook %d is nil", i)
		}
		stage, err := memberStageOf(m.GetStage(), "incoming delete hook")
		if err != nil {
			return nil, err
		}
		out[i] = IncomingDeleteHook{
			Table: ObjectID(m.GetTableId()),
			Hook:  ids.DeleteHookID(m.GetHookId()),
			Stage: stage,
		}
	}
	return out, nil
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
