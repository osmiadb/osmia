package bind

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type watchabilityKind uint8

const (
	watchabilityOK watchabilityKind = iota + 1
	watchabilityDenied
)

// Watchability reports whether a bound statement is statically deterministic
// and eligible for Watch. Its zero value fails closed as not watchable.
type Watchability struct {
	kind   watchabilityKind
	offset int
	msg    dberr.Msg
}

// Watchable returns the Watchability value allowing Watch.
func Watchable() Watchability {
	return Watchability{kind: watchabilityOK}
}

// NotWatchable returns a Watchability value rejecting Watch with the byte
// offset and client-safe message of the violated rule.
func NotWatchable(offset int, msg dberr.Msg) Watchability {
	if msg == (dberr.Msg{}) {
		msg = dberr.Const("this statement is not eligible for Watch")
	}
	return Watchability{kind: watchabilityDenied, offset: offset, msg: msg}
}

// WatchabilityCases holds one handler for each Watchability variant.
//
//exhaustruct:enforce
type WatchabilityCases[R any] struct {
	Watchable    func() R
	NotWatchable func(offset int, msg dberr.Msg) R
}

// Match runs the handler in c matching w. The zero Watchability fails closed
// through NotWatchable.
func (w Watchability) Match[R any](c WatchabilityCases[R]) R {
	switch w.kind {
	case watchabilityOK:
		return c.Watchable()
	case watchabilityDenied:
		return c.NotWatchable(w.offset, w.msg)
	}
	return c.NotWatchable(0, dberr.Const("this statement is not eligible for Watch"))
}

// IsWatchable reports whether w permits Watch.
func (w Watchability) IsWatchable() bool { return w.kind == watchabilityOK }

// Err returns nil when w permits Watch, or an INVALID_REQUEST error otherwise.
func (w Watchability) Err() error {
	return w.Match(WatchabilityCases[error]{
		Watchable: func() error { return nil },
		NotWatchable: func(_ int, msg dberr.Msg) error {
			return dberr.NewMsg(reasons.InvalidRequest, msg)
		},
	})
}

// MsgBytes returns the heap string bytes held by a NotWatchable message, or 0.
func (w Watchability) MsgBytes() int {
	if w.kind == watchabilityDenied {
		return len(w.msg.String())
	}
	return 0
}

type watchViolation struct {
	offset int
	msg    dberr.Msg
}

func (o *stmtOutput) recordWatchViolation(offset int, msg dberr.Msg) {
	if o.watchErr.IsSome() {
		return
	}
	o.watchErr = opt.Some(watchViolation{offset: offset, msg: msg})
}

func (o *stmtOutput) watchability() Watchability {
	if v, ok := o.watchErr.Get(); ok {
		return NotWatchable(v.offset, v.msg)
	}
	return Watchable()
}

// watchableTables classifies every table function for Watch eligibility.
// functions.TableKernels ensures any newly added table function fails
// compilation until classified here.
type watchableTables struct{}

func (watchableTables) Unnest(functions.Signature) bool          { return true }
func (watchableTables) ScheduledEvents(functions.Signature) bool { return true }
func (watchableTables) DeadLetters(functions.Signature) bool     { return true }
func (watchableTables) UnsettledEvents(functions.Signature) bool { return false }
func (watchableTables) CompletedEvents(functions.Signature) bool { return false }

var watchableTableAllowed = functions.TableKernels[bool](watchableTables{})

func tableFuncWatchable(fn functions.Function) bool {
	if fn.Kind() != functions.KindTable {
		return false
	}
	for _, form := range fn.Forms() {
		for _, sig := range form.Signatures() {
			if !watchableTableAllowed.Of(sig) {
				return false
			}
		}
	}
	return len(fn.Forms()) > 0
}

// checkWatchFunction records a Watch violation when fn is not allowed in a
// Watch query. The switch covers every functions.Dependence value and fails
// closed on any unknown value.
func (o *stmtOutput) checkWatchFunction(fn functions.Function, at int) {
	switch fn.Dependence() {
	case functions.DependenceArguments:
		return
	case functions.DependenceData:
		if tableFuncWatchable(fn) {
			return
		}
		o.recordWatchViolation(at, dberr.Sprintf("Watch does not allow %s at offset %d", dberr.IdentOf(fn), at))
		return
	case functions.DependenceTransaction, functions.DependenceCall:
		o.recordWatchViolation(at, dberr.Sprintf("Watch does not allow non-deterministic function %s at offset %d", dberr.IdentOf(fn), at))
		return
	}
	o.recordWatchViolation(at, dberr.Sprintf("Watch does not allow function %s at offset %d", dberr.IdentOf(fn), at))
}

func (g *passGates) markArrayQuery(sq *BoundSubquery) {
	if g.arrayQueries == nil {
		g.arrayQueries = map[*BoundSubquery]bool{}
	}
	g.arrayQueries[sq] = true
}

func (g *passGates) markExistsPosLitLimit(sq *BoundSubquery) {
	if g.existsPosLitLimit == nil {
		g.existsPosLitLimit = map[*BoundSubquery]bool{}
	}
	g.existsPosLitLimit[sq] = true
}

func (g *passGates) recordConstLimit(limitExpr *Expr, e syntax.Expr) {
	if limitExpr == nil || e == nil {
		return
	}
	v, typ, err := Constant(e)
	if err != nil || v.IsNull() || typ.Kind() != types.Int64 {
		return
	}
	switch v.AsInt64() {
	case 0:
		if g.zeroConstLimits == nil {
			g.zeroConstLimits = map[*Expr]bool{}
		}
		g.zeroConstLimits[limitExpr] = true
	case 1:
		if g.oneConstLimits == nil {
			g.oneConstLimits = map[*Expr]bool{}
		}
		g.oneConstLimits[limitExpr] = true
	}
}

func isPositiveIntLiteral(e syntax.Expr) bool {
	lit, ok := e.(*syntax.Literal)
	if !ok || lit.Kind != syntax.LiteralInt {
		return false
	}
	v, err := strconv.ParseInt(lit.Text.Raw(), 10, 64)
	return err == nil && v > 0
}

type catalogRefKind uint8

const (
	catalogRefName catalogRefKind = iota + 1
	catalogRefDescriptor
)

// CatalogRef identifies one catalog NameKey or DescriptorKey read during bind.
// Construct values only with NameCatalogRef or DescriptorCatalogRef.
type CatalogRef struct {
	kind catalogRefKind
	id   catalog.ObjectID
	name string
}

// NameCatalogRef returns a CatalogRef representing catalog.NameKey(ns, name).
func NameCatalogRef(ns catalog.ObjectID, name string) CatalogRef {
	return CatalogRef{kind: catalogRefName, id: ns, name: name}
}

// DescriptorCatalogRef returns a CatalogRef representing
// catalog.DescriptorKey(id).
func DescriptorCatalogRef(id catalog.ObjectID) CatalogRef {
	return CatalogRef{kind: catalogRefDescriptor, id: id}
}

// CatalogRefCases holds one handler for each CatalogRef variant.
//
//exhaustruct:enforce
type CatalogRefCases[R any] struct {
	Name       func(ns catalog.ObjectID, name string) R
	Descriptor func(id catalog.ObjectID) R
}

// Match runs the handler in c matching r. Panics on the zero CatalogRef.
func (r CatalogRef) Match[R any](c CatalogRefCases[R]) R {
	switch r.kind {
	case catalogRefName:
		return c.Name(r.id, r.name)
	case catalogRefDescriptor:
		return c.Descriptor(r.id)
	}
	panic(fmt.Sprintf("bind: invalid CatalogRef kind %d", r.kind)) // unreachable: only NameCatalogRef and DescriptorCatalogRef construct valid values
}

// Key returns the encoded KV key for r, or nil for the zero CatalogRef.
func (r CatalogRef) Key() []byte {
	switch r.kind {
	case catalogRefName:
		return catalog.NameKey(r.id, r.name)
	case catalogRefDescriptor:
		return catalog.DescriptorKey(r.id)
	}
	return nil
}

// NameLen returns the byte length of the object name for a name ref, or 0.
func (r CatalogRef) NameLen() int {
	if r.kind == catalogRefName {
		return len(r.name)
	}
	return 0
}

// CatalogRefRecorder wraps catalog.Reader instances during bind and records
// deduplicated CatalogRef entries in deterministic order.
type CatalogRefRecorder struct {
	refs []CatalogRef
}

// Wrap returns a catalog.Reader that records every Name and Descriptor lookup
// before delegating to r. It returns nil when r is nil.
func (rec *CatalogRefRecorder) Wrap(r catalog.Reader) catalog.Reader {
	if r == nil {
		return nil
	}
	return recordingCatalogReader{rec: rec, inner: r}
}

// Refs returns the deduplicated CatalogRefs in canonical order.
func (rec *CatalogRefRecorder) Refs() []CatalogRef {
	if len(rec.refs) == 0 {
		return nil
	}
	out := slices.Clone(rec.refs)
	slices.SortFunc(out, func(a, b CatalogRef) int {
		if c := cmp.Compare(a.kind, b.kind); c != 0 {
			return c
		}
		if c := cmp.Compare(a.id, b.id); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})
	return slices.Compact(out)
}

type recordingCatalogReader struct {
	rec   *CatalogRefRecorder
	inner catalog.Reader
}

func (r recordingCatalogReader) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	r.rec.refs = append(r.rec.refs, NameCatalogRef(ns, name))
	return r.inner.Name(ns, name)
}

func (r recordingCatalogReader) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	r.rec.refs = append(r.rec.refs, DescriptorCatalogRef(id))
	return r.inner.Descriptor(id)
}

// checkWatchable inspects the bound statement and every pre-prune bound
// subquery (including unreferenced WITH CTEs) for Watch source and ordering
// rules. Call before passGates.prune removes unreferenced CTEs.
func (s bindState) checkWatchable(st Statement) {
	if s.out.watchErr.IsSome() {
		return
	}
	sel, ok := st.(*Select)
	if !ok {
		s.out.recordWatchViolation(0, dberr.Const("Watch only accepts SELECT statements"))
		return
	}
	chk := watchChecker{
		out:  s.out,
		pass: s.pass,
		memo: map[*Query]cteKeySummary{},
	}
	chk.checkQuery(&sel.Query, true, s.cfg.paginated, false, false)
	for _, sq := range s.out.subqueries {
		if s.out.watchErr.IsSome() {
			return
		}
		if sq.Query == nil {
			continue
		}
		chk.checkQuery(sq.Query, false, false, s.pass.arrayQueries[sq], s.pass.existsPosLitLimit[sq])
	}
}

type watchUniqueKey struct {
	cols    []int
	orderOK bool
}

type cteKeySummary struct {
	atMostOne bool
	keys      []watchUniqueKey
	active    bool
	done      bool
}

type watchChecker struct {
	out  *stmtOutput
	pass *passGates
	memo map[*Query]cteKeySummary
}

func (c *watchChecker) checkQuery(q *Query, isTop, paginated, isArray, isExistsPosLitLimit bool) {
	for _, part := range q.selectParts() {
		for _, item := range part.From {
			if msg, bad := nonWatchableSourceMsg(item.Source); bad {
				c.out.recordWatchViolation(item.At, msg)
				return
			}
		}
	}
	needsOrder := isArray
	if !needsOrder && q.Limit != nil && !c.isZeroConstLimit(q) {
		if (!isTop || !paginated) && !isExistsPosLitLimit {
			needsOrder = true
		}
	}
	if !needsOrder {
		return
	}
	if c.atMostOneRow(q) || c.hasUniqueOrder(q) {
		return
	}
	if isArray {
		c.out.recordWatchViolation(0, dberr.Const("Watch requires ARRAY(<query>) to return at most one row or have a unique ORDER BY"))
		return
	}
	c.out.recordWatchViolation(0, dberr.Const("Watch requires LIMIT queries to return at most one row or have a unique ORDER BY"))
}

func nonWatchableSourceMsg(src Source) (dberr.Msg, bool) {
	type res struct {
		msg dberr.Msg
		bad bool
	}
	r := MatchSource(src, SourceHandlers[res]{
		Table:           func(*Table) res { return res{} },
		Stream:          func(*Stream) res { return res{} },
		ScheduledEvents: func(*ScheduledEvents) res { return res{} },
		DeadLetters:     func(*DeadLetters) res { return res{} },
		Unnest:          func(*Unnest) res { return res{} },
		WithRef:         func(*WithRef) res { return res{} },
		UnsettledEvents: func(*UnsettledEvents) res {
			return res{msg: dberr.Const("Watch does not allow unsettled_events()"), bad: true}
		},
		SystemView: func(sv *SystemView) res {
			return res{
				msg: dberr.Sprintf("Watch does not allow system view %s", dberr.Qualified(nameIdent("schema", catalog.SystemName), dberr.IdentOf(sv.View))),
				bad: true,
			}
		},
	})
	return r.msg, r.bad
}

func (c *watchChecker) isZeroConstLimit(q *Query) bool {
	return c.pass.zeroConstLimits[q.Limit] || constLimitEquals(q, 0)
}

func (c *watchChecker) isOneConstLimit(q *Query) bool {
	return c.pass.oneConstLimits[q.Limit] || constLimitEquals(q, 1)
}

func constLimitEquals(q *Query, want int64) bool {
	if q.Limit == nil {
		return false
	}
	v, ok := q.Limit.Constant()
	return ok && !v.IsNull() && v.Kind() == types.Int64 && v.AsInt64() == want
}

func (c *watchChecker) atMostOneRow(q *Query) bool {
	if c.isZeroConstLimit(q) {
		return true
	}
	if len(q.Parts) > 0 {
		return false
	}
	if len(q.From) == 0 {
		return true
	}
	if q.Grouped() && len(q.Keys) == 0 {
		return true
	}
	pinned := pinnedLocalSlots(q.Where)
	if q.Grouped() {
		if q.Fill != nil {
			return false
		}
		return allExprsPinned(q.Keys, pinned)
	}
	if len(q.From) != 1 {
		return false
	}
	one, keys := c.sourceUniqueKeys(q.From[0].Source)
	if one {
		return true
	}
	return slices.ContainsFunc(keys, func(uk watchUniqueKey) bool {
		return len(uk.cols) > 0 && allSlotsCovered(uk.cols, pinned, nil)
	})
}

func (c *watchChecker) hasUniqueOrder(q *Query) bool {
	if q.Switch != nil {
		if len(q.Switch.Branches) == 0 {
			return false
		}
		for _, br := range q.Switch.Branches {
			if !c.hasUniqueOrderWithKeys(q, br.Order) {
				return false
			}
		}
		return true
	}
	return c.hasUniqueOrderWithKeys(q, q.Order)
}

func (c *watchChecker) hasUniqueOrderWithKeys(q *Query, order []SortKey) bool {
	if len(order) == 0 && q.Where == nil {
		return false
	}
	sorted := sortedLocalSlots(order)
	pinned := pinnedLocalSlots(q.Where)
	if len(q.Parts) > 0 {
		return allResultItemsCovered(q.Items, sorted, nil)
	}
	if q.Distinct {
		return allResultItemsCovered(q.Items, sorted, pinned)
	}
	if q.Grouped() {
		var groupPinned map[int]bool
		if q.Fill == nil {
			groupPinned = pinned
		}
		for i, k := range q.Keys {
			if sorted[i] {
				continue
			}
			slot, ok := colSlot(k)
			if !ok || !groupPinned[slot] {
				return false
			}
		}
		return len(q.Keys) > 0
	}
	if len(q.From) == 2 {
		return allSelectItemsCovered(q.Items, order, sorted, pinned)
	}
	if len(q.From) != 1 {
		return false
	}
	if _, isUnnest := q.From[0].Source.(*Unnest); isUnnest {
		return allSelectItemsCovered(q.Items, order, sorted, pinned)
	}
	one, keys := c.sourceUniqueKeys(q.From[0].Source)
	if one {
		return true
	}
	return slices.ContainsFunc(keys, func(uk watchUniqueKey) bool {
		return uk.orderOK && len(uk.cols) > 0 && allSlotsCovered(uk.cols, pinned, sorted)
	})
}

func (c *watchChecker) sourceUniqueKeys(src Source) (atMostOne bool, keys []watchUniqueKey) {
	type res struct {
		one  bool
		keys []watchUniqueKey
	}
	r := MatchSource(src, SourceHandlers[res]{
		Table: func(t *Table) res {
			return res{keys: tableUniqueKeys(t)}
		},
		Stream: func(*Stream) res {
			return res{keys: []watchUniqueKey{
				{cols: []int{catalog.SeqColumn}, orderOK: true},
				{cols: []int{catalog.EventIDColumn}, orderOK: true},
			}}
		},
		ScheduledEvents: func(*ScheduledEvents) res {
			return res{keys: []watchUniqueKey{
				{cols: []int{catalog.SeqColumn}, orderOK: true},
				{cols: []int{catalog.EventIDColumn}, orderOK: true},
			}}
		},
		DeadLetters: func(*DeadLetters) res {
			return res{keys: []watchUniqueKey{
				{cols: []int{catalog.EventIDColumn}, orderOK: true},
			}}
		},
		UnsettledEvents: func(*UnsettledEvents) res { return res{} },
		SystemView:      func(*SystemView) res { return res{} },
		Unnest:          func(*Unnest) res { return res{} },
		WithRef: func(w *WithRef) res {
			if w.Query == nil || w.Query.Query == nil {
				return res{}
			}
			sum := c.cteUniqueKeys(w.Query.Query)
			return res{one: sum.atMostOne, keys: sum.keys}
		},
	})
	return r.one, r.keys
}

func tableUniqueKeys(t *Table) []watchUniqueKey {
	if t == nil || t.Def == nil {
		return nil
	}
	def := t.Def
	var out []watchUniqueKey
	if pkCols, _ := nonTenantKeyCols(def, def.PrimaryKey.Columns, t.EveryTenant()); len(pkCols) > 0 {
		out = append(out, watchUniqueKey{cols: pkCols, orderOK: true})
	}
	for _, u := range def.Uniques {
		cols, allNonNull := nonTenantKeyCols(def, u.Columns, t.EveryTenant())
		if len(cols) > 0 {
			out = append(out, watchUniqueKey{cols: cols, orderOK: allNonNull})
		}
	}
	return out
}

func nonTenantKeyCols(def *catalog.Table, colIDs []catalog.ColumnID, everyTenant bool) (positions []int, allNonNull bool) {
	allNonNull = true
	for _, id := range colIDs {
		if def.HasTenant() && id == def.TenantColumn && !everyTenant {
			continue
		}
		pos, ok := def.ColumnIndex(id)
		if !ok {
			return nil, false
		}
		if def.Columns[pos].Type.Nullable() {
			allNonNull = false
		}
		positions = append(positions, int(pos))
	}
	return positions, allNonNull
}

func (c *watchChecker) cteUniqueKeys(def *Query) cteKeySummary {
	if sum, ok := c.memo[def]; ok {
		if sum.done {
			return sum
		}
		return cteKeySummary{}
	}
	c.memo[def] = cteKeySummary{active: true}
	sum := c.computeCTEUniqueKeys(def)
	sum.done = true
	c.memo[def] = sum
	return sum
}

func (c *watchChecker) computeCTEUniqueKeys(def *Query) cteKeySummary {
	if c.isZeroConstLimit(def) || c.isOneConstLimit(def) {
		return cteKeySummary{atMostOne: true}
	}
	allCols := func(n int) []watchUniqueKey {
		if n == 0 {
			return nil
		}
		cols := make([]int, n)
		for i := range n {
			cols[i] = i
		}
		return []watchUniqueKey{{cols: cols, orderOK: true}}
	}
	if len(def.Parts) > 0 {
		if def.Dedup == len(def.Parts)+1 {
			return cteKeySummary{keys: allCols(len(def.Items))}
		}
		return cteKeySummary{}
	}
	if def.Distinct {
		return cteKeySummary{keys: allCols(len(def.Items))}
	}
	pinned := pinnedLocalSlots(def.Where)
	if def.Grouped() {
		if len(def.Keys) == 0 {
			return cteKeySummary{atMostOne: true}
		}
		var outCols []int
		for i, k := range def.Keys {
			if def.Fill == nil {
				if slot, ok := colSlot(k); ok && pinned[slot] {
					continue
				}
			}
			outIdx := findProjectedSlot(def.Items, i)
			if outIdx < 0 {
				return cteKeySummary{}
			}
			outCols = append(outCols, outIdx)
		}
		if len(outCols) == 0 {
			return cteKeySummary{atMostOne: true}
		}
		return cteKeySummary{keys: []watchUniqueKey{{cols: outCols, orderOK: true}}}
	}
	if len(def.From) == 0 {
		return cteKeySummary{atMostOne: true}
	}
	if len(def.From) != 1 {
		return cteKeySummary{}
	}
	one, innerKeys := c.sourceUniqueKeys(def.From[0].Source)
	if one {
		return cteKeySummary{atMostOne: true}
	}
	var out []watchUniqueKey
	for _, uk := range innerKeys {
		if len(uk.cols) == 0 {
			continue
		}
		var proj []int
		ok := true
		for _, srcSlot := range uk.cols {
			if pinned[srcSlot] {
				continue
			}
			outIdx := findProjectedSlot(def.Items, srcSlot)
			if outIdx < 0 {
				ok = false
				break
			}
			proj = append(proj, outIdx)
		}
		if !ok {
			continue
		}
		if len(proj) == 0 {
			return cteKeySummary{atMostOne: true}
		}
		out = append(out, watchUniqueKey{cols: proj, orderOK: uk.orderOK})
	}
	return cteKeySummary{keys: out}
}

func findProjectedSlot(items []*Expr, slot int) int {
	for i, item := range items {
		if s, ok := colSlot(item); ok && s == slot {
			return i
		}
	}
	return -1
}

func sortedLocalSlots(order []SortKey) map[int]bool {
	if len(order) == 0 {
		return nil
	}
	out := make(map[int]bool, len(order))
	for _, k := range order {
		if slot, ok := colSlot(k.Value); ok {
			out[slot] = true
		}
	}
	return out
}

func pinnedLocalSlots(where *Expr) map[int]bool {
	if where == nil {
		return nil
	}
	var pinned map[int]bool
	pin := func(col, other *Expr) {
		slot, ok := colSlot(col)
		if !ok || other.Deps.Items != 0 || other.Volatile {
			return
		}
		if pinned == nil {
			pinned = map[int]bool{}
		}
		pinned[slot] = true
	}
	for _, term := range andTerms(where) {
		MatchExprForm(term.Form(), ExprFormCases[struct{}]{
			Compare: func(f CompareForm) struct{} {
				if f.Op == syntax.OpEq {
					pin(f.Left, f.Right)
					pin(f.Right, f.Left)
				}
				return struct{}{}
			},
			Other:        func(OtherForm) struct{} { return struct{}{} },
			And:          func(AndForm) struct{} { return struct{}{} },
			Or:           func(OrForm) struct{} { return struct{}{} },
			Not:          func(NotForm) struct{} { return struct{}{} },
			Between:      func(BetweenForm) struct{} { return struct{}{} },
			In:           func(InForm) struct{} { return struct{}{} },
			IsNull:       func(IsNullForm) struct{} { return struct{}{} },
			Negated:      func(NegatedForm) struct{} { return struct{}{} },
			Has:          func(HasForm) struct{} { return struct{}{} },
			Optional:     func(OptionalForm) struct{} { return struct{}{} },
			TupleIn:      func(TupleInForm) struct{} { return struct{}{} },
			InQuery:      func(InQueryForm) struct{} { return struct{}{} },
			TupleInQuery: func(TupleInQueryForm) struct{} { return struct{}{} },
			Exists:       func(ExistsForm) struct{} { return struct{}{} },
			Subquery:     func(SubqueryForm) struct{} { return struct{}{} },
			Const:        func(ConstLeaf) struct{} { return struct{}{} },
			Param:        func(ParamLeaf) struct{} { return struct{}{} },
		})
	}
	return pinned
}

func colSlot(x *Expr) (int, bool) {
	if x == nil {
		return 0, false
	}
	if slot, ok := x.LocalSlot(); ok {
		return slot, true
	}
	if lc, ok := x.LinkColumn(); ok {
		if lp, ok := lc.DirectLocalPos(lc.RelOffset); ok {
			return lc.RelOffset + int(lp), true
		}
	}
	return 0, false
}

func allSlotsCovered(cols []int, pinned, sorted map[int]bool) bool {
	for _, s := range cols {
		if !pinned[s] && !sorted[s] {
			return false
		}
	}
	return true
}

func allExprsPinned(exprs []*Expr, pinned map[int]bool) bool {
	if len(exprs) == 0 {
		return false
	}
	for _, e := range exprs {
		slot, ok := colSlot(e)
		if !ok || !pinned[slot] {
			return false
		}
	}
	return true
}

func allResultItemsCovered(items []*Expr, resultSorted, fromPinned map[int]bool) bool {
	if len(items) == 0 {
		return false
	}
	for i, item := range items {
		if resultSorted[i] {
			continue
		}
		if slot, ok := colSlot(item); ok && fromPinned[slot] {
			continue
		}
		return false
	}
	return true
}

func allSelectItemsCovered(items []*Expr, order []SortKey, sorted, pinned map[int]bool) bool {
	if len(items) == 0 {
		return false
	}
	for _, item := range items {
		if slices.ContainsFunc(order, func(k SortKey) bool { return k.Value == item }) {
			continue
		}
		if slot, ok := colSlot(item); ok && (sorted[slot] || pinned[slot]) {
			continue
		}
		return false
	}
	return true
}
