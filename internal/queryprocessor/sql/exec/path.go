package exec

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// batchFollowed holds one prefetched target row in a finalized-page ascending
// multi-seek batch.
type batchFollowed struct {
	row   []types.Value
	found bool
}

// followed is the last row that a path of a statement read: the primary key
// values and tenant ID that named it, the row, and whether the target had it.
// held holds the row in the working memory of the statement while the
// statement keeps it.
type followed struct {
	key    []types.Value
	tenant string
	row    []types.Value
	found  bool
	held   *account.Statement
}

// sameKey reports whether a and b hold identical primary key values.
func sameKey(a, b []types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !types.Identical(a[i], b[i]) {
			return false
		}
	}
	return true
}

func (r *run) resolvePathTarget(p *bind.Path, tenantID string) (access.Table, error) {
	t := r.table(p.Target.TableRef)
	if t.EveryTenant() {
		if tenantID == "" {
			return access.Table{}, fmt.Errorf("the path %s reads the table %s of every tenant with no tenant ID", p.Name, t.Name)
		}
		id, err := tenant.Parse(p.Target.Def.TenantTypeID(), tenantID, "the tenant ID")
		if err != nil {
			return access.Table{}, err
		}
		t.Tenant = id
	}
	return t, nil
}

// Follow returns the row that the values key of the key of the target of the
// path p name, as bind.QueryRunner says. It reads the row by that key, the
// primary key or a UNIQUE constraint, in the tenant of the transaction, or in
// tenantID when the statement reads a TENANT KEY target across tenants: a
// read of one key of the primary key, and a read of the span of the entries
// with the values of the UNIQUE constraint, which the transaction records
// also when it holds no entry, and then of the row of the entry unless the
// entry holds each column that the statement reads through p. The statement keeps the last row of each path, also
// for its subqueries, so the expressions of one row that follow one path read
// it once, and a later row with the same key reads nothing. The kept row
// counts in the working memory of the statement.
func (r *run) Follow(p *bind.Path, key []types.Value, tenantID string) ([]types.Value, bool, error) {
	if batch := r.pathBatch[p.Index]; batch != nil {
		if t, err := r.resolvePathTarget(p, tenantID); err == nil {
			if rk, err := t.ValuesKey(p.Key, key); err == nil {
				if bf, ok := batch[string(rk)]; ok {
					return bf.row, bf.found, nil
				}
			}
		}
	}
	last := r.followed[p.Index]
	if last != nil && last.tenant == tenantID && sameKey(last.key, key) {
		return last.row, last.found, nil
	}
	t, err := r.resolvePathTarget(p, tenantID)
	if err != nil {
		return nil, false, err
	}
	cols := make([]access.Column, len(key))
	for i, v := range key {
		cols[i] = access.Column{Equal: [][]types.Value{{v}}}
	}
	rng := access.Range{Key: p.Key, Columns: cols}
	var row []types.Value
	size, found := 0, false
	c := r.claim(pathCursor(p.Index))
	tx, err := r.reader(c)
	if err == nil {
		err = access.Scan(tx, r.acct, t, rng, pathColumns(p), plan.PathSource(p), func(read access.Row, n int) (bool, error) {
			row, size, found = read.Values, n, true
			return false, nil
		})
	}
	c.release()
	if err != nil {
		return nil, false, err
	}
	if err := r.acct.Pass(size); err != nil {
		return nil, false, err
	}
	if last == nil {
		last = &followed{held: r.acct.Scope()}
		r.followed[p.Index] = last
	}
	last.held.Release()
	last.key, last.tenant, last.row, last.found = nil, "", nil, false
	if err := last.held.Hold(account.RowMemorySize(size, row)); err != nil {
		return nil, false, err
	}
	last.key, last.tenant, last.row, last.found = slices.Clone(key), tenantID, row, found
	return row, found, nil
}

// pathColumns returns the positions of the columns that the statement reads
// through p, for a scan by a UNIQUE constraint, which reads no row when its
// entries hold them, and nil for every column.
func pathColumns(p *bind.Path) []int {
	if p.Key.Kind == catalog.PrimaryKeyKind || p.AllColumns {
		return nil
	}
	return p.Columns
}

// forget drops the rows that the statement keeps of its paths, after it
// writes: a later step of a path reads the row again, with the writes of
// the statement.
func (r *run) forget() {
	for i, last := range r.followed {
		last.held.Release()
		delete(r.followed, i)
	}
	r.pathBatch = nil
}

func batchSubquery(x *bind.Expr) (q *bind.Subquery, allowDedup bool, ok bool) {
	if x == nil || x.Volatile {
		return nil, false, false
	}
	type res struct {
		q          *bind.Subquery
		allowDedup bool
		ok         bool
	}
	r := bind.MatchExprForm(x.Form(), bind.ExprFormCases[res]{
		Subquery:     func(f bind.SubqueryForm) res { return res{q: f.Query, allowDedup: true, ok: true} },
		InQuery:      func(f bind.InQueryForm) res { return res{q: f.Query, ok: true} },
		TupleInQuery: func(f bind.TupleInQueryForm) res { return res{q: f.Query, ok: true} },
		Exists:       func(bind.ExistsForm) res { return res{} },
		Other:        func(bind.OtherForm) res { return res{} },
		Compare:      func(bind.CompareForm) res { return res{} },
		And:          func(bind.AndForm) res { return res{} },
		Or:           func(bind.OrForm) res { return res{} },
		Not:          func(bind.NotForm) res { return res{} },
		Between:      func(bind.BetweenForm) res { return res{} },
		In:           func(bind.InForm) res { return res{} },
		IsNull:       func(bind.IsNullForm) res { return res{} },
		Negated:      func(bind.NegatedForm) res { return res{} },
		Has:          func(bind.HasForm) res { return res{} },
		Optional:     func(bind.OptionalForm) res { return res{} },
		TupleIn:      func(bind.TupleInForm) res { return res{} },
		Const:        func(bind.ConstLeaf) res { return res{} },
		Param:        func(bind.ParamLeaf) res { return res{} },
	})
	return r.q, r.allowDedup, r.ok
}

func isBatchableCorrelatedSubquery(x *bind.Expr) bool {
	q, _, ok := batchSubquery(x)
	return ok && !q.Fixed()
}

func needsItemsBatch(items []*bind.Expr, storedItem []int) bool {
	for j, x := range items {
		if storedItem != nil && storedItem[j] >= 0 {
			continue
		}
		if x.Batched() {
			return true
		}
	}
	return false
}

// prefetchPaths collects unconditional link-path targets across finalized rows,
// groups by hop depth (shallow to deep), deduplicates and sorts distinct target
// KV keys in ascending byte order, and reads each path in one forward cursor
// multi-seek pass into r.pathBatch.
func (r *run) prefetchPaths(rows [][]types.Value, items []*bind.Expr, storedItem []int, env *bind.Env, batchScope *account.Statement) (map[int]map[string]batchFollowed, bool, error) {
	if len(rows) == 0 {
		return nil, false, nil
	}
	seenPath := map[int]bool{}
	var pfs []bind.PathPrefetch
	for j, x := range items {
		if storedItem != nil && storedItem[j] >= 0 {
			continue
		}
		for _, pf := range x.Prefetches {
			if pf.Path == nil || seenPath[pf.Path.Index] {
				continue
			}
			seenPath[pf.Path.Index] = true
			pfs = append(pfs, pf)
		}
	}
	if len(pfs) == 0 {
		return nil, false, nil
	}
	slices.SortFunc(pfs, func(a, b bind.PathPrefetch) int {
		if c := cmp.Compare(a.Path.Hops, b.Path.Hops); c != 0 {
			return c
		}
		return cmp.Compare(a.Path.Index, b.Path.Index)
	})

	prevBatch := r.pathBatch
	batch := make(map[int]map[string]batchFollowed, len(pfs))
	for k, v := range prevBatch {
		batch[k] = v
	}
	r.pathBatch = batch

	type targetSeek struct {
		rk   []byte
		t    access.Table
		vals []types.Value
	}

	for _, pf := range pfs {
		p := pf.Path
		seenKey := map[string]struct{}{}
		seeks := make([]targetSeek, 0, len(rows))
		for _, row := range rows {
			keyVals, tenantID, ok, err := pf.KeyFn(row, env)
			if err != nil || !ok {
				continue
			}
			t, err := r.resolvePathTarget(p, tenantID)
			if err != nil {
				continue
			}
			rk, err := t.ValuesKey(p.Key, keyVals)
			if err != nil {
				continue
			}
			ks := string(rk)
			if _, dup := seenKey[ks]; dup {
				continue
			}
			seenKey[ks] = struct{}{}
			seeks = append(seeks, targetSeek{rk: rk, t: t, vals: keyVals})
		}
		if len(seeks) == 0 {
			continue
		}
		slices.SortFunc(seeks, func(a, b targetSeek) int {
			return bytes.Compare(a.rk, b.rk)
		})
		pathMap := make(map[string]batchFollowed, len(seeks))
		c := r.claim(pathCursor(p.Index))
		tx, err := r.reader(c)
		if err != nil {
			c.release()
			r.pathBatch = prevBatch
			return nil, false, err
		}
		src := plan.PathSource(p)
		for _, sk := range seeks {
			cols := make([]access.Column, len(sk.vals))
			for i, v := range sk.vals {
				cols[i] = access.Column{Equal: [][]types.Value{{v}}}
			}
			rng := access.Range{Key: p.Key, Columns: cols}
			var targetRow []types.Value
			size, found := 0, false
			err = access.Scan(tx, r.acct, sk.t, rng, pathColumns(p), src, func(read access.Row, n int) (bool, error) {
				targetRow, size, found = read.Values, n, true
				return false, nil
			})
			if err != nil {
				c.release()
				r.pathBatch = prevBatch
				return nil, false, err
			}
			if err := r.acct.Pass(size); err != nil {
				c.release()
				r.pathBatch = prevBatch
				return nil, false, err
			}
			charge := account.HashEntryOverhead + len(sk.rk) + account.RowMemorySize(size, targetRow)
			if err := batchScope.Hold(charge); err != nil {
				c.release()
				r.pathBatch = prevBatch
				return nil, false, err
			}
			pathMap[string(sk.rk)] = batchFollowed{row: targetRow, found: found}
		}
		c.release()
		batch[p.Index] = pathMap
	}
	return prevBatch, true, nil
}

type batchSubResult struct {
	val types.Value
	err error
}

// firstPlanScan returns the first Scan reachable in node, used to identify
// outer correlation slots of a correlated SELECT-list subquery.
func firstPlanScan(n plan.Node) *plan.Scan {
	if n == nil {
		return nil
	}
	if s, ok := n.(*plan.Scan); ok {
		return s
	}
	for _, in := range n.Inputs() {
		if s := firstPlanScan(in); s != nil {
			return s
		}
	}
	return nil
}

func outerCorrelationSlots(s *plan.Scan) []int {
	if s == nil {
		return nil
	}
	var slots []int
	addSlot := func(x *bind.Expr) {
		if x != nil {
			if slot, ok := x.OuterSlot(); ok && !slices.Contains(slots, slot) {
				slots = append(slots, slot)
			}
		}
	}
	for _, col := range s.Range.Columns {
		for _, eq := range col.Equal {
			if !eq.IsNull && len(eq.Values) == 1 {
				addSlot(eq.Values[0])
			}
		}
	}
	if s.Bitmap != nil && s.Bitmap.Where != nil {
		var walk func(e plan.BitmapPredicate)
		walk = func(e plan.BitmapPredicate) {
			if e == nil {
				return
			}
			plan.MatchBitmapPredicate(e, plan.BitmapPredicateCases[struct{}]{
				And: func(p *plan.AndPred) struct{} {
					for _, ch := range p.Children {
						walk(ch)
					}
					return struct{}{}
				},
				Eq: func(p *plan.EqPred) struct{} {
					addSlot(p.Value)
					return struct{}{}
				},
				PK: func(p *plan.PKPred) struct{} {
					for _, col := range p.KeyRange.Columns {
						for _, eq := range col.Equal {
							if !eq.IsNull && len(eq.Values) == 1 {
								addSlot(eq.Values[0])
							}
						}
					}
					return struct{}{}
				},
				Unique: func(p *plan.UniquePred) struct{} {
					for _, col := range p.KeyRange.Columns {
						for _, eq := range col.Equal {
							if !eq.IsNull && len(eq.Values) == 1 {
								addSlot(eq.Values[0])
							}
						}
					}
					return struct{}{}
				},
				Or:  func(*plan.OrPred) struct{} { return struct{}{} },
				Not: func(*plan.NotPred) struct{} { return struct{}{} },
				Optional: func(p *plan.OptionalPred) struct{} {
					walk(p.Pred)
					return struct{}{}
				},
				In:           func(*plan.InPred) struct{} { return struct{}{} },
				InQuery:      func(*plan.InQueryPred) struct{} { return struct{}{} },
				InArray:      func(*plan.InArrayPred) struct{} { return struct{}{} },
				Range:        func(*plan.RangePred) struct{} { return struct{}{} },
				IsNull:       func(*plan.IsNullPred) struct{} { return struct{}{} },
				Has:          func(*plan.HasPred) struct{} { return struct{}{} },
				HasAny:       func(*plan.HasAnyPred) struct{} { return struct{}{} },
				HasAll:       func(*plan.HasAllPred) struct{} { return struct{}{} },
				Link:         func(*plan.LinkPred) struct{} { return struct{}{} },
				NotDistinct:  func(*plan.NotDistinctPred) struct{} { return struct{}{} },
				TupleInQuery: func(*plan.TupleInQueryPred) struct{} { return struct{}{} },
				SemiJoin:     func(*plan.SemiJoinPred) struct{} { return struct{}{} },
			})
		}
		walk(s.Bitmap.Where)
	}
	return slots
}

// evalCorrelatedSubqueryBatch evaluates the correlated subquery item for
// each row of rows, in the order of the values of the slots that its scan
// reads by, and returns the result of each row. Two rows with the same
// values in each slot of the row that the query reads take one result: the
// query is not Volatile, so it gives them the same rows. It runs once for
// them, unless it reads the row in a way that Slots of the subquery does not
// name, or a value of one of the slots has more than one form, such as a
// JSON value. An item that evaluates an operand besides its subquery, as X
// IN (subquery) evaluates X, runs for each row: the slots do not name what
// the operand reads, and the result, the error, and the rows that the
// subquery reads before it stops depend on the value of the operand.
func (r *run) evalCorrelatedSubqueryBatch(item *bind.Expr, rows [][]types.Value, env *bind.Env, batchScope *account.Statement) ([]batchSubResult, error) {
	n := len(rows)
	results := make([]batchSubResult, n)
	if n == 0 {
		return results, nil
	}
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	q, allowDedup, ok := batchSubquery(item)
	if !ok {
		return results, nil
	}
	var slots []int
	if q.Index < len(r.subqueries) {
		slots = outerCorrelationSlots(firstPlanScan(r.subqueries[q.Index]))
	}
	dedup := allowDedup && !q.Volatile && !q.Opaque && exactSlots(rows, q.Slots)
	if dedup {
		for _, sl := range q.Slots {
			if !slices.Contains(slots, sl) {
				slots = append(slots, sl)
			}
		}
	}
	if len(slots) > 0 {
		slices.SortFunc(order, func(a, b int) int {
			ra, rb := rows[a], rows[b]
			for _, sl := range slots {
				if sl >= len(ra) || sl >= len(rb) {
					continue
				}
				va, vb := ra[sl], rb[sl]
				if va.IsNull() != vb.IsNull() {
					if va.IsNull() {
						return -1
					}
					return 1
				}
				if !va.IsNull() {
					if c := types.Compare(va, vb); c != 0 {
						return c
					}
				}
			}
			return cmp.Compare(a, b)
		})
	}
	prev := -1
	for _, idx := range order {
		var res batchSubResult
		if dedup && prev >= 0 && sameSlots(rows[prev], rows[idx], q.Slots) {
			res = results[prev]
		} else {
			v, err := item.Eval(rows[idx], env)
			res = batchSubResult{val: v, err: err}
		}
		prev = idx
		if res.err != nil {
			if perr := r.acct.Pass(0); perr != nil {
				return nil, perr
			}
			results[idx] = res
			continue
		}
		if err := batchScope.Hold(account.ValueMemorySize(res.val)); err != nil {
			return nil, err
		}
		results[idx] = res
	}
	return results, nil
}

// exactSlots reports whether each row of rows has the slots slots, and in
// each NULL or a value of a kind with an order: such a value has one form,
// so two values that types.Identical finds equal are the same value. A JSON
// value, and an Array, a Struct, or a Map, can have two forms of one value,
// such as 1 and 1.0.
func exactSlots(rows [][]types.Value, slots []int) bool {
	for _, row := range rows {
		for _, sl := range slots {
			if sl >= len(row) || !row[sl].IsNull() && !row[sl].Kind().Ordered() {
				return false
			}
		}
	}
	return true
}

// sameSlots reports whether a and b have the same value in each slot of
// slots.
func sameSlots(a, b []types.Value, slots []int) bool {
	for _, sl := range slots {
		if !types.Identical(a[sl], b[sl]) {
			return false
		}
	}
	return true
}

// projectBatch evaluates items over a finalized slice of input rows after
// prefetching all unconditional link paths and correlated subqueries in
// ascending key order, calling emitRow for each projected row in original order.
func (r *run) projectBatch(rows [][]types.Value, sizes []int, orderVals [][]types.Value, items []*bind.Expr, storedItem []int, env *bind.Env, emitRow func(i int, vals []types.Value, size int) (bool, error)) (bool, error) {
	if len(rows) == 0 {
		return true, nil
	}
	batchScope := r.acct.Scope()
	defer batchScope.Release()

	prevBatch, installed, err := r.prefetchPaths(rows, items, storedItem, env, batchScope)
	if err != nil {
		return false, err
	}
	if installed {
		defer func() { r.pathBatch = prevBatch }()
	}

	var subResults map[int][]batchSubResult
	for j, x := range items {
		if storedItem != nil && storedItem[j] >= 0 {
			continue
		}
		if !isBatchableCorrelatedSubquery(x) {
			continue
		}
		res, err := r.evalCorrelatedSubqueryBatch(x, rows, env, batchScope)
		if err != nil {
			return false, err
		}
		if subResults == nil {
			subResults = map[int][]batchSubResult{}
		}
		subResults[j] = res
	}

	for i, row := range rows {
		vals := make([]types.Value, len(items))
		for j, x := range items {
			if storedItem != nil && storedItem[j] >= 0 && orderVals != nil {
				vals[j] = orderVals[i][storedItem[j]]
				continue
			}
			if sr := subResults[j]; sr != nil {
				if sr[i].err != nil {
					return false, sr[i].err
				}
				vals[j] = sr[i].val
				continue
			}
			v, err := x.Eval(row, env)
			if err != nil {
				return false, err
			}
			vals[j] = v
		}
		sz := 0
		if sizes != nil {
			sz = account.RowMemorySize(sizes[i], vals)
		}
		more, err := emitRow(i, vals, sz)
		if err != nil || !more {
			return false, err
		}
	}
	return true, nil
}
