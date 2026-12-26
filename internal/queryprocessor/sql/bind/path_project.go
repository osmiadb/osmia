package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// projectLink compiles a multi-field projection h.(...) starting from a
// linkHandle h. When h is nullable, an unset/NULL link short-circuits the whole
// Struct to NULL without reading the target table. When h is ENFORCED and all
// projected items touch only target primary key columns, no target table read
// or Path is added. A default LINK always reads the target row, and its
// missing row makes the whole Struct NULL.
func (b pathBinder) projectLink(h *linkHandle, items []*syntax.ProjectItem, at, depth int, sc *scope) (*Expr, error) {
	compiled, err := b.compileLinkProject(h, items, at, depth, sc)
	if err != nil {
		return nil, err
	}
	deps := slices.Clone(h.keys)
	if compiled.tenantExpr != nil {
		deps = append(deps, compiled.tenantExpr)
	}
	keys := h.keys
	x := newExpr(compiled.typ, func(row []types.Value, env *Env) (types.Value, error) {
		keyVals := make([]types.Value, len(keys))
		for i, k := range keys {
			v, err := k.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if v.IsNull() {
				return types.Null(), nil
			}
			keyVals[i] = v
		}
		return compiled.eval(keyVals, row, env)
	}, deps...)
	x.Queries = x.Queries || compiled.queries
	pfs := newPrefetchSet(h.prefetches)
	for _, rp := range compiled.prefetches {
		pfs.add(PathPrefetch{
			Path: rp.path,
			KeyFn: func(row []types.Value, env *Env) ([]types.Value, string, bool, error) {
				keyVals := make([]types.Value, len(keys))
				for i, k := range keys {
					v, err := k.eval(row, env)
					if err != nil {
						return nil, "", false, err
					}
					if v.IsNull() {
						return nil, "", false, nil
					}
					keyVals[i] = v
				}
				return rp.keyFn(keyVals, row, env)
			},
		})
	}
	x.Prefetches = pfs.list
	return x, nil
}

// compiledLinkProject holds the compiled result of projecting a linkHandle
// given its already-evaluated non-NULL key values.
type compiledLinkProject struct {
	typ        types.Type
	eval       func(keyVals, row []types.Value, env *Env) (types.Value, error)
	tenantExpr *Expr
	queries    bool
	prefetches []relPrefetch
}

// linkItemEval evaluates one field of a link projection given the link's
// non-NULL keyVals and (if the projection reads the target table) its
// targetRow.
type linkItemEval func(keyVals, targetRow, row []types.Value, env *Env) (types.Value, error)

// compileLinkProject compiles items against linkHandle h. The returned eval
// function expects keyVals to be non-NULL values matching h.keys.
func (b pathBinder) compileLinkProject(h *linkHandle, items []*syntax.ProjectItem, at, depth int, sc *scope) (compiledLinkProject, error) {
	if r := b.s.ec.rule; r != nil && r.allowLinks {
		return compiledLinkProject{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s uses a multi-field projection at the offset %d, which a TTL expression does not allow", r.what, at))
	}
	if len(items) > types.MaxFields {
		return compiledLinkProject{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("a Struct has %d fields, more than the limit of %d", len(items), types.MaxFields))
	}
	fields := make([]types.Field, len(items))
	evals := make([]linkItemEval, len(items))
	seen := make(map[string]bool, len(items))
	needsRow := false
	firstReadAt := 0
	anyQueries := false
	var tenantExpr *Expr

	recordRowRead := func(readAt int) {
		if !needsRow {
			needsRow = true
			firstReadAt = readAt
		} else {
			firstReadAt = min(firstReadAt, readAt)
		}
	}

	var nestedRelPfs []itemPrefetch
	if !h.link.Enforced {
		recordRowRead(at)
	}

	for i, item := range items {
		fieldSyntax := item.Parts[len(item.Parts)-1]
		if item.Alias != nil {
			fieldSyntax = item.Alias
		}
		fieldName := fieldSyntax.Name
		if seen[fieldName] {
			return compiledLinkProject{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("two fields of the projection .(...) at the offset %d have the name %s; give one of them another name with AS", item.Parts[0].At, dberr.IdentOf(fieldSyntax)))
		}
		seen[fieldName] = true

		ft, fn, itemNeedsRow, itemReadAt, itemQueries, itemTenant, itemPfs, err := b.compileLinkProjectItem(h, item, depth, sc)
		if err != nil {
			return compiledLinkProject{}, err
		}
		fields[i] = types.Field{Name: fieldName, Type: ft}
		evals[i] = fn
		if itemNeedsRow {
			recordRowRead(itemReadAt)
		}
		anyQueries = anyQueries || itemQueries
		if tenantExpr == nil && itemTenant != nil {
			tenantExpr = itemTenant
		}
		nestedRelPfs = append(nestedRelPfs, itemPfs...)
	}

	st, err := types.StructOf(fields)
	if err != nil {
		return compiledLinkProject{}, err
	}
	outType := st
	if h.orNull() {
		outType, err = types.NullableOf(st)
		if err != nil {
			return compiledLinkProject{}, err
		}
	}

	var p *Path
	if needsRow {
		if sc.nesting(depth)+h.hops+1 > syntax.MaxDepth {
			return compiledLinkProject{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the statement nests more than the limit of %d levels", syntax.MaxDepth))
		}
		p = b.path(h, firstReadAt)
		p.reads(-1)
		anyQueries = true
		if tenantExpr == nil {
			tenantExpr, err = b.resolveTenant(h, p.Target, firstReadAt)
			if err != nil {
				return compiledLinkProject{}, err
			}
		}
	}

	relIdent := h.rel.nameIdent()
	enforced := h.link.Enforced
	relPfs := newRelPrefetchSet()
	if p != nil {
		relPfs.add(relPrefetch{
			path: p,
			keyFn: func(keyVals, row []types.Value, env *Env) ([]types.Value, string, bool, error) {
				tid, err := evalTenantID(p, tenantExpr, relIdent, row, env)
				if err != nil {
					return nil, "", false, err
				}
				return keyVals, tid, true, nil
			},
		})
	}
	for _, np := range nestedRelPfs {
		relPfs.add(relPrefetch{
			path: np.path,
			keyFn: func(keyVals, row []types.Value, env *Env) ([]types.Value, string, bool, error) {
				var targetRow []types.Value
				if p != nil {
					tid, err := evalTenantID(p, tenantExpr, relIdent, row, env)
					if err != nil {
						return nil, "", false, err
					}
					var found bool
					targetRow, found, err = env.Queries.Follow(p.Ref(), keyVals, tid)
					switch {
					case err != nil:
						return nil, "", false, err
					case !found:
						return nil, "", false, missing(enforced, p)
					}
				}
				return np.keyFn(keyVals, targetRow, row, env)
			},
		})
	}

	return compiledLinkProject{
		typ:        outType,
		tenantExpr: tenantExpr,
		queries:    anyQueries,
		prefetches: relPfs.list,
		eval: func(keyVals, row []types.Value, env *Env) (types.Value, error) {
			var targetRow []types.Value
			if p != nil {
				tenantID, err := evalTenantID(p, tenantExpr, relIdent, row, env)
				if err != nil {
					return types.Value{}, err
				}
				var found bool
				targetRow, found, err = env.Queries.Follow(p.Ref(), keyVals, tenantID)
				switch {
				case err != nil:
					return types.Value{}, err
				case !found:
					return types.Null(), missing(enforced, p)
				}
			}
			vals := make([]types.Value, len(evals))
			for i, fn := range evals {
				v, err := fn(keyVals, targetRow, row, env)
				if err != nil {
					return types.Value{}, err
				}
				vals[i] = v
			}
			if err := env.Step(len(vals)); err != nil {
				return types.Value{}, err
			}
			v := types.StructValue(vals)
			if err := opkernel.CheckComputed(env.Work, account.ValueMemorySize(v), dberr.Sprintf("the projection .(...)"), at); err != nil {
				return types.Value{}, err
			}
			return v, nil
		},
	}, nil
}

type itemPrefetch struct {
	path  *Path
	keyFn func(keyVals, targetRow, row []types.Value, env *Env) ([]types.Value, string, bool, error)
}

// compileLinkProjectItem compiles one item inside h.(...), starting from the
// target row of h, which exists when the item is evaluated.
func (b pathBinder) compileLinkProjectItem(h *linkHandle, item *syntax.ProjectItem, depth int, sc *scope) (
	typ types.Type, fn linkItemEval, needsRow bool, readAt int, queries bool, tenantExpr *Expr, pfs []itemPrefetch, err error,
) {
	first := item.Parts[0]
	if pos, ok := h.targetDef.ColumnIndexByName(first.Name); ok && h.targetDef.Columns[pos].Stage == catalog.StagePublic {
		col := h.targetDef.Columns[pos]
		colType := col.Type
		var baseEval linkItemEval
		if pkIdx, ok := h.shortcut(col.ID).Get(); ok {
			baseEval = func(keyVals, _, _ []types.Value, _ *Env) (types.Value, error) {
				return keyVals[pkIdx], nil
			}
		} else {
			needsRow, readAt = true, first.At
			baseEval = func(_, targetRow, _ []types.Value, _ *Env) (types.Value, error) {
				return targetRow[pos], nil
			}
		}
		typ, fn, err = finishStructItem(colType, baseEval, item.Parts[1:], item.Items, item.Parts[len(item.Parts)-1].At)
		return typ, fn, needsRow, readAt, false, nil, nil, err
	}
	nextLnk, ok := h.targetDef.LinkByName(first.Name)
	if !ok || nextLnk.Stage != catalog.StagePublic {
		return types.Type{}, nil, false, 0, false, nil, nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(h.targetSchema+"."+h.targetObject), dberr.IdentOf(first)))
	}
	return b.compileNestedLinkProjectItem(h, &nextLnk, item, depth, sc)
}

// compileNestedLinkProjectItem resolves a relative item inside h.(...) whose
// first part names a LINK on h.targetDef. It takes each further step that
// reads no row, a step to an ENFORCED link whose columns are all in the
// primary key of the previous target, in one loop that maps the keys, and
// recurses only at a step that reads a row. It checks the limit of nesting
// before it recurses, so its recursion and its evaluation stay within the
// limit however long the item is.
func (b pathBinder) compileNestedLinkProjectItem(h *linkHandle, nextLnk *catalog.Link, item *syntax.ProjectItem, depth int, sc *scope) (
	typ types.Type, fn linkItemEval, needsRow bool, readAt int, queries bool, tenantExpr *Expr, pfs []itemPrefetch, err error,
) {
	keyGetters := make([]linkItemEval, len(nextLnk.Columns))
	nextNullable := false
	for i, colID := range nextLnk.Columns {
		pos, ok := h.targetDef.ColumnIndex(colID)
		if !ok {
			return types.Type{}, nil, false, 0, false, nil, nil, dberr.Internal(fmt.Errorf("the link %s of table %d references missing column %d", nextLnk.Name, h.targetDef.ID, colID))
		}
		if pkIdx, ok := h.shortcut(colID).Get(); ok {
			keyGetters[i] = func(keyVals, _, _ []types.Value, _ *Env) (types.Value, error) {
				return keyVals[pkIdx], nil
			}
		} else {
			if !needsRow {
				needsRow, readAt = true, item.Parts[0].At
			}
			keyGetters[i] = func(_, targetRow, _ []types.Value, _ *Env) (types.Value, error) {
				return targetRow[pos], nil
			}
		}
		if h.targetDef.Columns[pos].Type.Nullable() {
			nextNullable = true
		}
	}
	nextHops := h.hops
	if needsRow {
		nextHops++
	}
	child, err := b.projectStep(h, nextLnk, item.Parts[0].At, nextHops, nextNullable)
	if err != nil {
		return types.Type{}, nil, false, 0, false, nil, nil, err
	}
	if needsRow && sc.nesting(depth)+nextHops > syntax.MaxDepth {
		return types.Type{}, nil, false, 0, false, nil, nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the statement nests more than the limit of %d levels", syntax.MaxDepth))
	}

	perm := make([]int, len(keyGetters))
	for i := range perm {
		perm[i] = i
	}
	restParts := item.Parts[1:]
	orNull := false
	for len(restParts) > 0 {
		if pos, isCol := child.targetDef.ColumnIndexByName(restParts[0].Name); isCol && child.targetDef.Columns[pos].Stage == catalog.StagePublic {
			break
		}
		lnk, ok := child.targetDef.LinkByName(restParts[0].Name)
		if !ok || lnk.Stage != catalog.StagePublic || slices.ContainsFunc(lnk.Columns, func(c catalog.ColumnID) bool { return !child.shortcut(c).IsSome() }) {
			break
		}
		next := make([]int, len(lnk.Columns))
		for i, c := range lnk.Columns {
			idx, _ := child.shortcut(c).Get()
			next[i] = perm[idx]
		}
		orNull = orNull || child.nullable
		child, err = b.projectStep(child, &lnk, restParts[0].At, child.hops, false)
		if err != nil {
			return types.Type{}, nil, false, 0, false, nil, nil, err
		}
		perm = next
		restParts = restParts[1:]
	}

	evalNextKeys := func(keyVals, targetRow, row []types.Value, env *Env) ([]types.Value, bool, error) {
		vals := make([]types.Value, len(keyGetters))
		for i, g := range keyGetters {
			v, err := g(keyVals, targetRow, row, env)
			if err != nil {
				return nil, false, err
			}
			if v.IsNull() {
				return nil, false, nil
			}
			vals[i] = v
		}
		nextKeyVals := make([]types.Value, len(perm))
		for i, j := range perm {
			nextKeyVals[i] = vals[j]
		}
		return nextKeyVals, true, nil
	}

	if len(restParts) == 0 {
		if len(item.Items) == 0 {
			return types.Type{}, nil, false, 0, false, nil, nil, bareLinkError(child)
		}
		compiled, err := b.compileLinkProject(child, item.Items, child.at, depth, sc)
		if err != nil {
			return types.Type{}, nil, false, 0, false, nil, nil, err
		}
		ft := compiled.typ
		if orNull {
			ft = typerule.OrNone(ft)
		}
		outPfs := make([]itemPrefetch, 0, len(compiled.prefetches))
		for _, cp := range compiled.prefetches {
			outPfs = append(outPfs, itemPrefetch{
				path: cp.path,
				keyFn: func(keyVals, targetRow, row []types.Value, env *Env) ([]types.Value, string, bool, error) {
					nkv, ok, err := evalNextKeys(keyVals, targetRow, row, env)
					if err != nil || !ok {
						return nil, "", ok, err
					}
					return cp.keyFn(nkv, row, env)
				},
			})
		}
		return ft, func(keyVals, targetRow, row []types.Value, env *Env) (types.Value, error) {
			nextKeyVals, ok, err := evalNextKeys(keyVals, targetRow, row, env)
			if err != nil {
				return types.Value{}, err
			}
			if !ok {
				return types.Null(), nil
			}
			return compiled.eval(nextKeyVals, row, env)
		}, needsRow, readAt, compiled.queries, compiled.tenantExpr, outPfs, nil
	}

	subItem := &syntax.ProjectItem{
		Parts: restParts,
		Items: item.Items,
	}
	ft, subEval, childNeedsRow, childReadAt, childQueries, childTenant, childPfs, err := b.compileLinkProjectItem(child, subItem, depth, sc)
	if err != nil {
		return types.Type{}, nil, false, 0, false, nil, nil, err
	}
	if orNull || child.nullable {
		ft = typerule.OrNone(ft)
	}
	var childPath *Path
	if childNeedsRow {
		if sc.nesting(depth)+child.hops+1 > syntax.MaxDepth {
			return types.Type{}, nil, false, 0, false, nil, nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the statement nests more than the limit of %d levels", syntax.MaxDepth))
		}
		childPath = b.path(child, childReadAt)
		childPath.reads(-1)
		childQueries = true
		if childTenant == nil {
			childTenant, err = b.resolveTenant(child, childPath.Target, childReadAt)
			if err != nil {
				return types.Type{}, nil, false, 0, false, nil, nil, err
			}
		}
	}
	relIdent := child.rel.nameIdent()
	childEnforced := child.link.Enforced
	var outPfs []itemPrefetch
	if childPath != nil {
		outPfs = append(outPfs, itemPrefetch{
			path: childPath,
			keyFn: func(keyVals, targetRow, row []types.Value, env *Env) ([]types.Value, string, bool, error) {
				nkv, ok, err := evalNextKeys(keyVals, targetRow, row, env)
				if err != nil || !ok {
					return nil, "", ok, err
				}
				tid, err := evalTenantID(childPath, childTenant, relIdent, row, env)
				if err != nil {
					return nil, "", false, err
				}
				return nkv, tid, true, nil
			},
		})
	}
	for _, cp := range childPfs {
		outPfs = append(outPfs, itemPrefetch{
			path: cp.path,
			keyFn: func(keyVals, targetRow, row []types.Value, env *Env) ([]types.Value, string, bool, error) {
				nkv, ok, err := evalNextKeys(keyVals, targetRow, row, env)
				if err != nil || !ok {
					return nil, "", ok, err
				}
				var childRow []types.Value
				if childPath != nil {
					tid, err := evalTenantID(childPath, childTenant, relIdent, row, env)
					if err != nil {
						return nil, "", false, err
					}
					var found bool
					childRow, found, err = env.Queries.Follow(childPath.Ref(), nkv, tid)
					switch {
					case err != nil:
						return nil, "", false, err
					case !found:
						return nil, "", false, missing(childEnforced, childPath)
					}
				}
				return cp.keyFn(nkv, childRow, row, env)
			},
		})
	}
	return ft, func(keyVals, targetRow, row []types.Value, env *Env) (types.Value, error) {
		nextKeyVals, ok, err := evalNextKeys(keyVals, targetRow, row, env)
		if err != nil {
			return types.Value{}, err
		}
		if !ok {
			return types.Null(), nil
		}
		var childRow []types.Value
		if childPath != nil {
			tenantID, err := evalTenantID(childPath, childTenant, relIdent, row, env)
			if err != nil {
				return types.Value{}, err
			}
			var found bool
			childRow, found, err = env.Queries.Follow(childPath.Ref(), nextKeyVals, tenantID)
			switch {
			case err != nil:
				return types.Value{}, err
			case !found:
				return types.Null(), missing(childEnforced, childPath)
			}
		}
		return subEval(nextKeyVals, childRow, row, env)
	}, needsRow, readAt, childQueries, childTenant, outPfs, nil
}

// projectStep checks and records a step of an item inside h.(...) to the LINK
// lnk of h.targetDef at the offset at, and returns its handle, whose keys
// come from the item: it has hops row-reading steps before its target, and
// can be NULL when nullable or when lnk is not ENFORCED.
func (b pathBinder) projectStep(h *linkHandle, lnk *catalog.Link, at, hops int, nullable bool) (*linkHandle, error) {
	if r := b.s.ec.rule; r != nil && r.allowLinks {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s uses a multi-field projection at the offset %d, which a TTL expression does not allow", r.what, at))
	}
	if err := b.s.ec.rule.path(at); err != nil {
		return nil, err
	}
	targetDef, schema, object, err := b.linkTarget(lnk)
	if err != nil {
		return nil, err
	}
	if b.s.ec.rule == nil {
		across, err := stmtBinder(b).checkTableAccess(targetDef, schema+"."+object)
		if err != nil {
			return nil, err
		}
		b.s.out.readsAcross(across)
		if err := b.s.out.recordLinkTargetSelect(schema, object, targetDef, across, b.s.ec.crossPriv(), dberr.Qualified(h.pathIdent, dberr.IdentOf(*lnk))); err != nil {
			return nil, err
		}
	}
	b.s.out.recordUsedLink(h.targetDef.ID, lnk.ID, h.targetSchema+"."+h.targetObject, lnk.Name)
	return &linkHandle{
		rel:          h.rel,
		relScope:     h.relScope,
		relLevel:     h.relLevel,
		originTable:  h.targetSchema + "." + h.targetObject,
		link:         lnk,
		targetDef:    targetDef,
		targetSchema: schema,
		targetObject: object,
		pathName:     h.pathName + "." + lnk.Name,
		pathIdent:    dberr.Qualified(h.pathIdent, dberr.IdentOf(*lnk)),
		hops:         hops,
		nullable:     nullable || !lnk.Enforced,
		tenantExpr:   h.tenantExpr,
		at:           at,
	}, nil
}

// finishStructItem applies remaining .field parts and an optional nested .(...)
// projection to a value produced by baseEval of type baseType.
func finishStructItem(baseType types.Type, baseEval linkItemEval, rest []*syntax.Ident, nested []*syntax.ProjectItem, nestedAt int) (types.Type, linkItemEval, error) {
	typ := baseType
	var getters []func(types.Value) types.Value
	for _, name := range rest {
		g, nextType, err := field(typ, name)
		if err != nil {
			return types.Type{}, nil, err
		}
		getters = append(getters, g)
		typ = nextType
	}
	var projFn func(types.Value, *Env) (types.Value, error)
	if len(nested) > 0 {
		var err error
		typ, projFn, err = compileStructProject(typ, nested, nestedAt)
		if err != nil {
			return types.Type{}, nil, err
		}
	}
	if len(getters) == 0 && projFn == nil {
		return typ, baseEval, nil
	}
	return typ, func(keyVals, targetRow, row []types.Value, env *Env) (types.Value, error) {
		v, err := baseEval(keyVals, targetRow, row, env)
		if err != nil {
			return types.Value{}, err
		}
		for _, g := range getters {
			v = g(v)
		}
		if projFn != nil {
			return projFn(v, env)
		}
		return v, nil
	}, nil
}

// compileStructProject compiles items against a Struct or Nullable(Struct)
// type t. If t is Nullable(Struct(...)), a NULL input short-circuits to NULL
// and the result type is Nullable(Struct(...)).
func compileStructProject(t types.Type, items []*syntax.ProjectItem, at int) (types.Type, func(types.Value, *Env) (types.Value, error), error) {
	if t.Kind() != types.Struct {
		return types.Type{}, nil, typerule.Mismatch(at, dberr.Sprintf("the projection .(...) takes a LINK path or a Struct, and its operand has the type %s", dberr.IdentOf(t)))
	}
	if len(items) > types.MaxFields {
		return types.Type{}, nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("a Struct has %d fields, more than the limit of %d", len(items), types.MaxFields))
	}
	nullable := t.Nullable()
	base := t.NonNull()

	fields := make([]types.Field, len(items))
	evals := make([]func(types.Value, *Env) (types.Value, error), len(items))
	seen := make(map[string]bool, len(items))
	for i, item := range items {
		fieldSyntax := item.Parts[len(item.Parts)-1]
		if item.Alias != nil {
			fieldSyntax = item.Alias
		}
		fieldName := fieldSyntax.Name
		if seen[fieldName] {
			return types.Type{}, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("two fields of the projection .(...) at the offset %d have the name %s; give one of them another name with AS", item.Parts[0].At, dberr.IdentOf(fieldSyntax)))
		}
		seen[fieldName] = true

		ft, fn, err := compileStructProjectItem(base, item)
		if err != nil {
			return types.Type{}, nil, err
		}
		fields[i] = types.Field{Name: fieldName, Type: ft}
		evals[i] = fn
	}
	st, err := types.StructOf(fields)
	if err != nil {
		return types.Type{}, nil, err
	}
	outType := st
	if nullable {
		outType, err = types.NullableOf(st)
		if err != nil {
			return types.Type{}, nil, err
		}
	}
	return outType, func(v types.Value, env *Env) (types.Value, error) {
		if v.IsNull() {
			return types.Null(), nil
		}
		vals := make([]types.Value, len(evals))
		for i, fn := range evals {
			fv, err := fn(v, env)
			if err != nil {
				return types.Value{}, err
			}
			vals[i] = fv
		}
		if err := env.Step(len(vals)); err != nil {
			return types.Value{}, err
		}
		out := types.StructValue(vals)
		if err := opkernel.CheckComputed(env.Work, account.ValueMemorySize(out), dberr.Sprintf("the projection .(...)"), at); err != nil {
			return types.Value{}, err
		}
		return out, nil
	}, nil
}

// compileStructProjectItem compiles one item inside a non-NULL Struct
// projection.
func compileStructProjectItem(base types.Type, item *syntax.ProjectItem) (types.Type, func(types.Value, *Env) (types.Value, error), error) {
	typ := base
	getters := make([]func(types.Value) types.Value, len(item.Parts))
	for i, name := range item.Parts {
		g, nextType, err := field(typ, name)
		if err != nil {
			return types.Type{}, nil, err
		}
		getters[i] = g
		typ = nextType
	}
	var projFn func(types.Value, *Env) (types.Value, error)
	if len(item.Items) > 0 {
		var err error
		typ, projFn, err = compileStructProject(typ, item.Items, item.Parts[len(item.Parts)-1].At)
		if err != nil {
			return types.Type{}, nil, err
		}
	}
	return typ, func(v types.Value, env *Env) (types.Value, error) {
		for _, g := range getters {
			v = g(v)
		}
		if projFn != nil {
			return projFn(v, env)
		}
		return v, nil
	}, nil
}
