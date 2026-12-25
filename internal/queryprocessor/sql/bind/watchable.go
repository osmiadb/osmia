package bind

import (
	"cmp"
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
	switch w.kind {
	case watchabilityOK:
		return nil
	case watchabilityDenied:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s at offset %d", w.msg, w.offset))
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Const("this statement is not eligible for Watch"))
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
		o.recordWatchViolation(at, dberr.Sprintf("Watch does not allow %s", dberr.IdentOf(fn)))
		return
	case functions.DependenceTransaction, functions.DependenceCall:
		o.recordWatchViolation(at, dberr.Sprintf("Watch does not allow non-deterministic function %s", dberr.IdentOf(fn)))
		return
	}
	o.recordWatchViolation(at, dberr.Sprintf("Watch does not allow function %s", dberr.IdentOf(fn)))
}

// CheckRawWatchability checks non-catalog Watch rules on an unbound SELECT AST
// (no CROSS TENANT, no system.* views, and every known function satisfies
// Watch dependence and table-function rules).
func CheckRawWatchability(q *syntax.Query) error {
	if q == nil {
		return dberr.New(reasons.InvalidRequest, "Watch only accepts SELECT statements")
	}
	var out stmtOutput
	syntax.Walk(q, func(n syntax.Node) syntax.WalkAction {
		if out.watchErr.IsSome() {
			return syntax.WalkStop
		}
		switch x := n.(type) {
		case *syntax.Query:
			if x.CrossTenant {
				out.recordWatchViolation(x.Pos(), dberr.Const("Watch does not accept CROSS TENANT queries"))
				return syntax.WalkStop
			}
		case *syntax.TableName:
			if x.Name != nil && x.Name.Schema != nil && x.Name.Name != nil && x.Name.Schema.Name == catalog.SystemName {
				out.recordWatchViolation(x.Pos(), dberr.Sprintf("Watch does not allow system view %s", dberr.Qualified(nameIdent("schema", catalog.SystemName), dberr.IdentOf(x.Name.Name))))
				return syntax.WalkStop
			}
		case *syntax.TableFunc:
			if x.Name != nil {
				if fn, ok := functions.Lookup(rawLowerASCII(x.Name.Name)); ok {
					out.checkWatchFunction(fn, x.Pos())
				}
			}
		case *syntax.Call:
			if x.Name != nil {
				if fn, ok := functions.Lookup(rawLowerASCII(x.Name.Name)); ok {
					out.checkWatchFunction(fn, x.Name.At)
				}
			}
		}
		return syntax.WalkContinue
	})
	return out.watchability().Err()
}

func rawLowerASCII(s string) string {
	for i := range len(s) {
		if c := s[i]; 'A' <= c && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if 'A' <= b[j] && b[j] <= 'Z' {
					b[j] += 'a' - 'A'
				}
			}
			return string(b)
		}
	}
	return s
}

type limitKind uint8

const (
	limitOther limitKind = iota
	limitZero
	limitOne
)

type limitInfo struct {
	pos  int
	kind limitKind
}

func (g *passGates) markArrayQuery(sq *BoundSubquery, at int) {
	if g.arrayQueries == nil {
		g.arrayQueries = map[*BoundSubquery]int{}
	}
	g.arrayQueries[sq] = at
}

func (g *passGates) markExistsPosLitLimit(sq *BoundSubquery) {
	if g.existsPosLitLimit == nil {
		g.existsPosLitLimit = map[*BoundSubquery]bool{}
	}
	g.existsPosLitLimit[sq] = true
}

func (g *passGates) recordLimit(limitExpr *Expr, e syntax.Expr) {
	if limitExpr == nil || e == nil {
		return
	}
	info := limitInfo{pos: e.Pos(), kind: limitOther}
	if v, typ, err := Constant(e); err == nil && !v.IsNull() && typ.Kind() == types.Int64 {
		switch v.AsInt64() {
		case 0:
			info.kind = limitZero
		case 1:
			info.kind = limitOne
		}
	}
	if g.limits == nil {
		g.limits = map[*Expr]limitInfo{}
	}
	g.limits[limitExpr] = info
}

func (g *passGates) recordExprSyntax(x *Expr, e syntax.Expr) {
	if x == nil || e == nil {
		return
	}
	if g.exprSyntax == nil {
		g.exprSyntax = map[*Expr]syntax.Expr{}
	}
	g.exprSyntax[x] = e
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
func (s bindState) checkWatchable(st Statement, stmtPos int) {
	if s.out.watchErr.IsSome() {
		return
	}
	sel, ok := st.(*Select)
	if !ok {
		s.out.recordWatchViolation(stmtPos, dberr.Const("Watch only accepts SELECT statements"))
		return
	}
	chk := watchChecker{
		out:  s.out,
		pass: s.pass,
		memo: map[*Query]cteKeySummary{},
	}
	chk.checkQuery(&sel.Query, true, s.cfg.paginated, opt.None[int](), false)
	for _, sq := range s.out.subqueries {
		if s.out.watchErr.IsSome() {
			return
		}
		if sq.Query == nil {
			continue
		}
		arrayAt := opt.None[int]()
		if at, ok := s.pass.arrayQueries[sq]; ok {
			arrayAt = opt.Some(at)
		}
		chk.checkQuery(sq.Query, false, false, arrayAt, s.pass.existsPosLitLimit[sq])
	}
}

// fromSlot, groupSlot, and resultSlot name distinct row-slot spaces so the
// compiler rejects mixing FROM-row positions, GROUP BY output positions, and
// SELECT result positions.
type (
	fromSlot   int
	groupSlot  int
	resultSlot int
)

type watchUniqueKey struct {
	cols    []fromSlot
	orderOK bool
}

type cteUniqueKey struct {
	cols    []resultSlot
	orderOK bool
}

type cteKeySummary struct {
	atMostOne bool
	keys      []cteUniqueKey
	done      bool
}

type watchChecker struct {
	out  *stmtOutput
	pass *passGates
	memo map[*Query]cteKeySummary
}

func (c *watchChecker) checkQuery(q *Query, isTop, paginated bool, arrayAt opt.Val[int], isExistsPosLitLimit bool) {
	for _, part := range q.selectParts() {
		for _, item := range part.From {
			if msg, bad := nonWatchableSourceMsg(item.Source); bad {
				c.out.recordWatchViolation(item.At, msg)
				return
			}
		}
	}
	needsOrder := arrayAt.IsSome()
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
	if at, isArray := arrayAt.Get(); isArray {
		c.out.recordWatchViolation(at, dberr.Const("Watch requires ARRAY(<query>) to return at most one row or have a unique ORDER BY"))
		return
	}
	c.out.recordWatchViolation(c.pass.limits[q.Limit].pos, dberr.Const("Watch requires LIMIT queries to return at most one row or have a unique ORDER BY"))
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
		CompletedEvents: func(*CompletedEvents) res {
			return res{msg: dberr.Const("Watch does not allow completed_events()"), bad: true}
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
	return c.pass.limits[q.Limit].kind == limitZero || constLimitEquals(q, 0)
}

func (c *watchChecker) isOneConstLimit(q *Query) bool {
	return c.pass.limits[q.Limit].kind == limitOne || constLimitEquals(q, 1)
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
	pinned := pinnedFromSlots(q.Where)
	if q.Grouped() {
		if q.Fill != nil {
			return false
		}
		return allFromExprsPinned(q.Keys, pinned)
	}
	if len(q.From) != 1 {
		return false
	}
	one, keys := c.sourceUniqueKeys(q.From[0].Source)
	if one {
		return true
	}
	return slices.ContainsFunc(keys, func(uk watchUniqueKey) bool {
		return len(uk.cols) > 0 && allFromSlotsCovered(uk.cols, pinned, nil)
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
	pinned := pinnedFromSlots(q.Where)
	if len(q.Parts) > 0 {
		return allResultItemsCovered(q, sortedResultSlots(order), nil)
	}
	if q.Distinct {
		return allResultItemsCovered(q, sortedResultSlots(order), pinned)
	}
	if q.Grouped() {
		sorted := sortedGroupSlots(q, order)
		var groupPinned map[fromSlot]bool
		if q.Fill == nil {
			groupPinned = pinned
		}
		for i, k := range q.Keys {
			if sorted[groupSlot(i)] {
				continue
			}
			fs, ok := fromSlotOf(k)
			if !ok || !groupPinned[fs] {
				return false
			}
		}
		return len(q.Keys) > 0
	}
	sorted := sortedFromSlots(order)
	if len(q.From) == 2 {
		return c.allSelectItemsCovered(q.Items, order, sorted, pinned)
	}
	if len(q.From) != 1 {
		return false
	}
	if _, isUnnest := q.From[0].Source.(*Unnest); isUnnest {
		return c.allSelectItemsCovered(q.Items, order, sorted, pinned)
	}
	one, keys := c.sourceUniqueKeys(q.From[0].Source)
	if one {
		return true
	}
	return slices.ContainsFunc(keys, func(uk watchUniqueKey) bool {
		return uk.orderOK && len(uk.cols) > 0 && allFromSlotsCovered(uk.cols, pinned, sorted)
	})
}

func (c *watchChecker) sourceUniqueKeys(src Source) (atMostOne bool, keys []watchUniqueKey) {
	type res struct {
		one  bool
		keys []watchUniqueKey
	}
	r := MatchSource(src, SourceHandlers[res]{
		Table: func(t *Table) res {
			one, keys := tableUniqueKeys(t)
			return res{one: one, keys: keys}
		},
		Stream: func(*Stream) res {
			return res{keys: []watchUniqueKey{
				{cols: []fromSlot{catalog.SeqColumn}, orderOK: true},
				{cols: []fromSlot{catalog.EventIDColumn}, orderOK: true},
			}}
		},
		ScheduledEvents: func(*ScheduledEvents) res {
			return res{keys: []watchUniqueKey{
				{cols: []fromSlot{catalog.SeqColumn}, orderOK: true},
				{cols: []fromSlot{catalog.EventIDColumn}, orderOK: true},
			}}
		},
		DeadLetters: func(*DeadLetters) res {
			return res{keys: []watchUniqueKey{
				{cols: []fromSlot{catalog.EventIDColumn}, orderOK: true},
			}}
		},
		UnsettledEvents: func(*UnsettledEvents) res { return res{} },
		CompletedEvents: func(*CompletedEvents) res { return res{} },
		SystemView:      func(*SystemView) res { return res{} },
		Unnest:          func(*Unnest) res { return res{} },
		WithRef: func(w *WithRef) res {
			if w.Query == nil || w.Query.Query == nil {
				return res{}
			}
			sum := c.cteUniqueKeys(w.Query.Query)
			out := make([]watchUniqueKey, len(sum.keys))
			for i, uk := range sum.keys {
				cols := make([]fromSlot, len(uk.cols))
				for j, rs := range uk.cols {
					cols[j] = fromSlot(rs)
				}
				out[i] = watchUniqueKey{cols: cols, orderOK: uk.orderOK}
			}
			return res{one: sum.atMostOne, keys: out}
		},
	})
	return r.one, r.keys
}

func tableUniqueKeys(t *Table) (atMostOne bool, keys []watchUniqueKey) {
	if t == nil || t.Def == nil {
		return false, nil
	}
	def := t.Def
	if pkCols, _, ok := nonTenantKeyCols(def, def.PrimaryKey.Columns, t.EveryTenant()); ok {
		if len(pkCols) == 0 {
			return true, nil
		}
		keys = append(keys, watchUniqueKey{cols: pkCols, orderOK: true})
	}
	for _, u := range def.Uniques {
		if u.Stage != catalog.StagePublic {
			continue
		}
		cols, allNonNull, ok := nonTenantKeyCols(def, u.Columns, t.EveryTenant())
		if !ok {
			continue
		}
		if len(cols) == 0 && allNonNull {
			return true, nil
		}
		if len(cols) > 0 {
			keys = append(keys, watchUniqueKey{cols: cols, orderOK: allNonNull})
		}
	}
	return false, keys
}

func nonTenantKeyCols(def *catalog.Table, colIDs []catalog.ColumnID, everyTenant bool) (positions []fromSlot, allNonNull, ok bool) {
	if len(colIDs) == 0 {
		return nil, false, false
	}
	allNonNull = true
	for _, id := range colIDs {
		pos, found := def.ColumnIndex(id)
		if !found {
			return nil, false, false
		}
		if def.Columns[pos].Type.Nullable() {
			allNonNull = false
		}
		if def.HasTenant() && id == def.TenantColumn && !everyTenant {
			continue
		}
		positions = append(positions, fromSlot(pos))
	}
	return positions, allNonNull, true
}

func (c *watchChecker) cteUniqueKeys(def *Query) cteKeySummary {
	if sum, ok := c.memo[def]; ok {
		if sum.done {
			return sum
		}
		return cteKeySummary{}
	}
	c.memo[def] = cteKeySummary{}
	sum := c.computeCTEUniqueKeys(def)
	sum.done = true
	c.memo[def] = sum
	return sum
}

func (c *watchChecker) computeCTEUniqueKeys(def *Query) cteKeySummary {
	if c.isZeroConstLimit(def) || c.isOneConstLimit(def) {
		return cteKeySummary{atMostOne: true}
	}
	allCols := func(n int) []cteUniqueKey {
		if n == 0 {
			return nil
		}
		cols := make([]resultSlot, n)
		for i := range n {
			cols[i] = resultSlot(i)
		}
		return []cteUniqueKey{{cols: cols, orderOK: true}}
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
	pinned := pinnedFromSlots(def.Where)
	if def.Grouped() {
		if len(def.Keys) == 0 {
			return cteKeySummary{atMostOne: true}
		}
		var outCols []resultSlot
		for i, k := range def.Keys {
			if def.Fill == nil {
				if fs, ok := fromSlotOf(k); ok && pinned[fs] {
					continue
				}
			}
			outIdx, ok := findProjectedGroupSlot(def, groupSlot(i))
			if !ok {
				return cteKeySummary{}
			}
			outCols = append(outCols, outIdx)
		}
		if len(outCols) == 0 {
			return cteKeySummary{atMostOne: true}
		}
		return cteKeySummary{keys: []cteUniqueKey{{cols: outCols, orderOK: true}}}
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
	var out []cteUniqueKey
	for _, uk := range innerKeys {
		if len(uk.cols) == 0 {
			continue
		}
		var proj []resultSlot
		ok := true
		for _, srcSlot := range uk.cols {
			if pinned[srcSlot] {
				continue
			}
			outIdx, found := findProjectedFromSlot(def.Items, srcSlot)
			if !found {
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
		out = append(out, cteUniqueKey{cols: proj, orderOK: uk.orderOK})
	}
	return cteKeySummary{keys: out}
}

func findProjectedGroupSlot(def *Query, gs groupSlot) (resultSlot, bool) {
	for i, item := range def.Items {
		if s, ok := groupSlotOf(item); ok && s == gs {
			return resultSlot(i), true
		}
	}
	if gs < 0 || int(gs) >= len(def.Keys) {
		return 0, false
	}
	keyFS, ok := fromSlotOf(def.Keys[gs])
	if !ok {
		return 0, false
	}
	for i, item := range def.Items {
		if fs, ok := linkFromSlotOf(item); ok && fs == keyFS {
			return resultSlot(i), true
		}
	}
	return 0, false
}

func findProjectedFromSlot(items []*Expr, fs fromSlot) (resultSlot, bool) {
	for i, item := range items {
		if s, ok := localFromSlotOf(item); ok && s == fs {
			return resultSlot(i), true
		}
	}
	for i, item := range items {
		if s, ok := linkFromSlotOf(item); ok && s == fs {
			return resultSlot(i), true
		}
	}
	return 0, false
}

func sortedResultSlots(order []SortKey) map[resultSlot]bool {
	if len(order) == 0 {
		return nil
	}
	out := make(map[resultSlot]bool, len(order))
	for _, k := range order {
		if rs, ok := resultSlotOf(k.Value); ok {
			out[rs] = true
		}
	}
	return out
}

func sortedGroupSlots(q *Query, order []SortKey) map[groupSlot]bool {
	if len(order) == 0 {
		return nil
	}
	out := make(map[groupSlot]bool, len(order))
	for _, k := range order {
		if gs, ok := groupSlotOf(k.Value); ok {
			out[gs] = true
			continue
		}
		if fs, ok := linkFromSlotOf(k.Value); ok {
			for i, key := range q.Keys {
				if kfs, ok := fromSlotOf(key); ok && kfs == fs {
					out[groupSlot(i)] = true
				}
			}
		}
	}
	return out
}

func sortedFromSlots(order []SortKey) map[fromSlot]bool {
	if len(order) == 0 {
		return nil
	}
	out := make(map[fromSlot]bool, len(order))
	for _, k := range order {
		if fs, ok := fromSlotOf(k.Value); ok {
			out[fs] = true
		}
	}
	return out
}

func pinnedFromSlots(where *Expr) map[fromSlot]bool {
	if where == nil {
		return nil
	}
	var pinned map[fromSlot]bool
	pin := func(col, other *Expr) {
		fs, ok := fromSlotOf(col)
		if !ok || other.Deps.Items != 0 || other.Volatile {
			return
		}
		if pinned == nil {
			pinned = map[fromSlot]bool{}
		}
		pinned[fs] = true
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

func localFromSlotOf(x *Expr) (fromSlot, bool) {
	if x == nil {
		return 0, false
	}
	slot, ok := x.LocalSlot()
	return fromSlot(slot), ok
}

func linkFromSlotOf(x *Expr) (fromSlot, bool) {
	if x == nil {
		return 0, false
	}
	lc, ok := x.LinkColumn()
	if !ok {
		return 0, false
	}
	lp, ok := lc.DirectLocalPos(lc.RelOffset)
	if !ok {
		return 0, false
	}
	return fromSlot(lc.RelOffset + int(lp)), true
}

func fromSlotOf(x *Expr) (fromSlot, bool) {
	if fs, ok := localFromSlotOf(x); ok {
		return fs, true
	}
	return linkFromSlotOf(x)
}

func groupSlotOf(x *Expr) (groupSlot, bool) {
	if x == nil {
		return 0, false
	}
	slot, ok := x.LocalSlot()
	return groupSlot(slot), ok
}

func resultSlotOf(x *Expr) (resultSlot, bool) {
	if x == nil {
		return 0, false
	}
	slot, ok := x.LocalSlot()
	return resultSlot(slot), ok
}

func allFromSlotsCovered(cols []fromSlot, pinned, sorted map[fromSlot]bool) bool {
	for _, s := range cols {
		if !pinned[s] && !sorted[s] {
			return false
		}
	}
	return true
}

func allFromExprsPinned(exprs []*Expr, pinned map[fromSlot]bool) bool {
	if len(exprs) == 0 {
		return false
	}
	for _, e := range exprs {
		fs, ok := fromSlotOf(e)
		if !ok || !pinned[fs] {
			return false
		}
	}
	return true
}

func allResultItemsCovered(q *Query, resultSorted map[resultSlot]bool, fromPinned map[fromSlot]bool) bool {
	if len(q.Items) == 0 {
		return false
	}
	for i, item := range q.Items {
		if resultSorted[resultSlot(i)] {
			continue
		}
		if itemIsPinned(q, item, fromPinned) {
			continue
		}
		return false
	}
	return true
}

func itemIsPinned(q *Query, item *Expr, fromPinned map[fromSlot]bool) bool {
	if len(fromPinned) == 0 {
		return false
	}
	if q.Grouped() {
		if q.Fill != nil {
			return false
		}
		if gs, ok := groupSlotOf(item); ok {
			if gs < 0 || int(gs) >= len(q.Keys) {
				return false
			}
			fs, ok := fromSlotOf(q.Keys[gs])
			return ok && fromPinned[fs]
		}
		fs, ok := linkFromSlotOf(item)
		return ok && fromPinned[fs]
	}
	fs, ok := fromSlotOf(item)
	return ok && fromPinned[fs]
}

func (c *watchChecker) allSelectItemsCovered(items []*Expr, order []SortKey, sorted, pinned map[fromSlot]bool) bool {
	if len(items) == 0 {
		return false
	}
	for _, item := range items {
		itemSyn, hasItemSyn := c.pass.exprSyntax[item]
		if slices.ContainsFunc(order, func(k SortKey) bool {
			if k.Value == item {
				return true
			}
			if !hasItemSyn {
				return false
			}
			orderSyn, ok := c.pass.exprSyntax[k.Value]
			return ok && syntax.SameExpr(itemSyn, orderSyn)
		}) {
			continue
		}
		if fs, ok := fromSlotOf(item); ok && (sorted[fs] || pinned[fs]) {
			continue
		}
		return false
	}
	return true
}
