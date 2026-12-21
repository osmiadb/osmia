package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// PathIdent returns the validated identifier for p.Name.
func (p *Path) PathIdent() dberr.Ident { return p.pathIdent }

// Path is a table-reading hop of a LINK path in a statement: the read of the
// target row by primary key for one (origin relation, path name) pair.
type Path struct {
	// Index is the index of the path in the paths of its statement.
	Index int
	// Name is the path as EXPLAIN and TX_CONFLICT show it: the name/alias of
	// the origin read followed by the LINK names, such as e.manager.manager.
	Name      string
	pathIdent dberr.Ident
	// At is the offset of the origin read in the text of the statement: of its
	// item of FROM, or 0 for the table of an INSERT, an UPDATE, or a DELETE.
	// First is the offset of the first name in the text whose step reads the
	// target table of this path.
	At, First int
	// Hops is the number of table-reading hops up to and including this path.
	Hops int
	// Target is the table that the last LINK names, with the tenant ID of the
	// transaction.
	Target Table
	// OriginTable is the qualified name of the table owning the last LINK, and
	// LinkName is the name of that LINK (used for REFERENCE_VIOLATION metadata).
	OriginTable, LinkName string
	// Optional is true when every step that reads the path is inside an
	// OPTIONAL item: a run that omits the items does not read it.
	Optional bool
	// Key is the key of Target that the last LINK names, by which the path
	// reads its rows: the primary key, or a UNIQUE constraint.
	Key catalog.Key
	// Columns holds the positions of the columns of Target that the
	// statement reads through the path, when AllColumns is false. A read by
	// a UNIQUE constraint whose entries hold each of them reads no row.
	Columns    []int
	AllColumns bool
}

// Ref returns the PathRef of p for QueryRunner.Follow.
func (p *Path) Ref() PathRef { return PathRef{Index: p.Index} }

// LinkHop describes one LINK traversal step from an origin table to a target
// table.
type LinkHop struct {
	Link      *catalog.Link
	OriginDef *catalog.Table
	Target    Table
	// ColPos holds Link.Columns positions in OriginDef (or event schema if nil).
	ColPos []catalog.ColPos
	// Nullable is true when any constituent column of Link in OriginDef is
	// Nullable.
	Nullable bool
	// Path is the deduplicated table-reading Path for this hop, or nil when
	// this hop takes the primary-key shortcut and does not read Target.
	Path *Path
}

// LinkColumn describes a column of a target table reached by traversing one or
// more LINK hops from a base table in the current query level.
type LinkColumn struct {
	// RelOffset is the starting slot offset of the origin relation in the
	// current query level's row.
	RelOffset int
	// RelAt is the SQL byte offset of the origin relation.
	RelAt int
	// Hops are the LINK hops from the origin table to the target table.
	Hops []LinkHop
	// ColPos is the column position in the final hop's Target.Def.
	ColPos catalog.ColPos
	// Key is the index of ColPos in the key of the final hop's Target.Def
	// that its link names when the final hop takes the key shortcut without
	// reading Target.Def.
	Key opt.Val[int]
}

// DirectLocalPos returns the local column position in the origin table when lc
// is a 1-hop key-shortcut link column whose nullability cannot diverge from
// that local column (no other constituent column of the link is Nullable).
func (lc LinkColumn) DirectLocalPos(relOffset int) (catalog.ColPos, bool) {
	if lc.RelOffset != relOffset || len(lc.Hops) != 1 {
		return 0, false
	}
	keyIdx, ok := lc.Key.Get()
	if !ok {
		return 0, false
	}
	hop := lc.Hops[0]
	for i, cp := range hop.ColPos {
		if i != keyIdx && hop.OriginDef.Columns[cp].Type.Nullable() {
			return 0, false
		}
	}
	return hop.ColPos[keyIdx], true
}

// PathPrefetch describes an unconditional LINK path read made when evaluating
// an expression, used by the executor to batch-prefetch distinct target keys
// in ascending KV key order for finalized output rows.
type PathPrefetch struct {
	Path  *Path
	KeyFn func(row []types.Value, env *Env) (keyVals []types.Value, tenantID string, ok bool, err error)
}

// relPrefetch is a PathPrefetch relative to an already-evaluated parent link
// handle's non-NULL keyVals.
type relPrefetch struct {
	path  *Path
	keyFn func(keyVals, row []types.Value, env *Env) (targetKeys []types.Value, tenantID string, ok bool, err error)
}

// linkHandle represents a resolved LINK step in a path or projection, before a
// target column, further LINK, or multi-field projection .(...) is chosen.
// A linkHandle is not a value expression by itself.
type linkHandle struct {
	rel          *relation
	relScope     *scope
	relLevel     int
	originTable  string
	link         *catalog.Link
	targetDef    *catalog.Table
	targetSchema string
	targetObject string
	pathName     string
	pathIdent    dberr.Ident
	hops         int
	keys         []*Expr
	nullable     bool
	tenantExpr   *Expr
	at           int
	chain        []LinkHop
	prefetches   []PathPrefetch
}

// shortcut returns the position of the column col in the key of the target
// of h that its link names when a read of col takes its value from the keys
// of h without the read of the target row, and opt.None[int]() otherwise.
// Only an ENFORCED link takes the shortcut: its target row exists, with the
// values of the keys of h in the columns of that key. The target row of a
// default LINK can be missing, and then each column of it is NULL, so a read
// of any column of it reads the row.
func (h *linkHandle) shortcut(col catalog.ColumnID) opt.Val[int] {
	if !h.link.Enforced {
		return opt.None[int]()
	}
	key, _ := h.targetDef.TargetKey(h.link.TargetUnique)
	if idx := slices.Index(key, col); idx >= 0 {
		return opt.Some(idx)
	}
	return opt.None[int]()
}

// orNull reports whether a value that h reaches can be NULL for h alone: a
// constituent column of h can be NULL, or the target row of a default LINK
// can be missing.
func (h *linkHandle) orNull() bool { return h.nullable || !h.link.Enforced }

// missing returns the result of a read of the path p of h whose target row
// is missing: NULL for a default LINK, and for an ENFORCED one the error
// that missingTarget gives.
func missing(enforced bool, p *Path) error {
	if enforced {
		return missingTarget(p)
	}
	return nil
}

// nesting returns the number of levels of nesting around a step of a path in
// the scope s, whose name is at the level of nesting depth: depth, plus the
// items of FROM of the query of each enclosing level.
func (s *scope) nesting(depth int) int {
	for sc := s; sc != nil && sc.level != nil; sc = sc.parent {
		depth += sc.level.items
	}
	return depth
}

// bareLinkError returns INVALID_REQUEST when a LINK is used directly as a value
// without following a column, further LINK, or multi-field projection .(...).
func bareLinkError(h *linkHandle) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the link %s at the offset %d is not a value; follow it with .<column>, .<link>, or .(...)", h.pathIdent, h.at))
}

// startLink resolves a table-level LINK lnk on relation rel (at scope defScope,
// nesting level lvl) into a linkHandle. It enforces kept-expression rules,
// table access checks, constituent column resolution (including GROUP BY), and
// records UseLink.
func (b binder) startLink(defScope *scope, lvl int, rel *relation, lnk *catalog.Link, at int) (*linkHandle, error) {
	if rel.asyncEvent {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("RETURNING of EMIT ASYNC INTO at the offset %d follows the LINK %s of the event, whose rows are in the partition of the receiver; read them in a transaction of the receiver", at, dberr.IdentOf(*lnk)))
	}
	if err := b.rule.path(at); err != nil {
		return nil, err
	}
	targetDef, targetSchema, targetObject, err := b.linkTarget(lnk)
	if err != nil {
		return nil, err
	}
	targetFull := targetSchema + "." + targetObject
	if b.rule == nil {
		across, err := b.checkTableAccess(targetDef, targetFull)
		if err != nil {
			return nil, err
		}
		b.readsAcross(across)
	}
	switch {
	case rel.table != nil:
		b.recordUsedLink(rel.table.ID, lnk.ID, rel.schema+"."+rel.object, lnk.Name)
	case rel.events != nil:
		b.recordUsedLink(rel.eventsID, lnk.ID, rel.eventsName, lnk.Name)
	}
	keys := make([]*Expr, len(lnk.Columns))
	colPos := make([]catalog.ColPos, len(lnk.Columns))
	nullable := false
	for i, colID := range lnk.Columns {
		cp, slot, ok := rel.linkColumn(colID)
		if !ok {
			return nil, dberr.Internal(fmt.Errorf("the link %s of %s.%s references missing column %d", lnk.Name, rel.schema, rel.object, colID))
		}
		x, err := defScope.read(columnRef{rel: rel, pos: slot}, lvl, at, b.optional)
		if err != nil {
			return nil, err
		}
		keys[i] = x
		colPos[i] = cp
		if rel.columns[slot].Type.Nullable() {
			nullable = true
		}
	}
	originTable := rel.object
	if rel.schema != "" {
		originTable = rel.schema + "." + rel.object
	}
	return &linkHandle{
		rel:          rel,
		relScope:     defScope,
		relLevel:     lvl,
		originTable:  originTable,
		link:         lnk,
		targetDef:    targetDef,
		targetSchema: targetSchema,
		targetObject: targetObject,
		pathName:     rel.nameText() + "." + lnk.Name,
		pathIdent:    dberr.Qualified(rel.nameIdent(), dberr.IdentOf(*lnk)),
		hops:         0,
		keys:         keys,
		nullable:     nullable,
		at:           at,
		chain: []LinkHop{{
			Link:      lnk,
			OriginDef: rel.table,
			Target:    b.pathTable(targetDef, targetSchema, targetObject),
			ColPos:    colPos,
			Nullable:  nullable,
		}},
	}, nil
}

// resolveTenant returns the expression reading the origin row's tenant column
// when a cross-tenant query traverses into a TENANT KEY target table, or nil
// otherwise.
func (b binder) resolveTenant(h *linkHandle, target Table, at int) (*Expr, error) {
	if !target.EveryTenant() {
		return nil, nil
	}
	if h.tenantExpr != nil {
		return h.tenantExpr, nil
	}
	if h.rel.tenant <= 0 {
		return nil, dberr.Internal(fmt.Errorf("the path %s reads the TENANT KEY table %s across tenants from a relation without a tenant column", h.pathName, target.Name))
	}
	txExpr, err := h.relScope.read(columnRef{rel: h.rel, pos: h.rel.tenant - 1}, h.relLevel, at, b.optional)
	if err != nil {
		return nil, err
	}
	h.tenantExpr = txExpr
	return txExpr, nil
}

// followLinkStep advances a linkHandle h by one name: either a column on the
// target table (returning an *Expr) or a further LINK on the target table
// (returning the next *linkHandle).
func (b binder) followLinkStep(h *linkHandle, name *syntax.Ident, depth int, sc *scope) (*Expr, *linkHandle, error) {
	if pos, ok := h.targetDef.ColumnIndexByName(name.Name); ok {
		x, err := b.linkColumn(h, pos, name.At, depth, sc)
		return x, nil, err
	}
	if nextLnk, ok := h.targetDef.LinkByName(name.Name); ok {
		nextH, err := b.stepLink(h, &nextLnk, name.At, depth, sc)
		return nil, nextH, err
	}
	return nil, nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(h.targetSchema+"."+h.targetObject), dberr.IdentOf(name)))
}

// linkColumn resolves column pos of h.targetDef from linkHandle h.
// The columns of the key of the target that an ENFORCED link names take the
// key shortcut without
// reading the target table, while still checking all constituent columns of a
// nullable link and short-circuiting to NULL if any constituent column is
// NULL. Every other column reads the target row, and a missing row of a
// default LINK gives NULL.
func (b binder) linkColumn(h *linkHandle, pos catalog.ColPos, at, depth int, sc *scope) (*Expr, error) {
	col := h.targetDef.Columns[pos]
	typ := col.Type
	if h.orNull() {
		typ = orNone(typ)
	}
	makeLinkCol := func(p *Path, key opt.Val[int]) opt.Val[ColumnOrigin] {
		if h.relLevel != 0 || h.rel.table == nil {
			return opt.None[ColumnOrigin]()
		}
		hops := slices.Clip(h.chain)
		if p != nil && len(hops) > 0 {
			hops = slices.Clone(hops)
			hops[len(hops)-1].Path = p
		}
		return opt.Some(LinkColumnRef(LinkColumn{
			RelOffset: h.rel.offset,
			RelAt:     h.rel.at,
			Hops:      hops,
			ColPos:    pos,
			Key:       key,
		}))
	}
	if pkIdx, ok := h.shortcut(col.ID).Get(); ok {
		x := shortcutKey(typ, h.keys, pkIdx, h.nullable)
		x.Origin = makeLinkCol(nil, opt.Some(pkIdx))
		x.Prefetches = slices.Clone(h.prefetches)
		return x, nil
	}
	if sc.nesting(depth)+h.hops+1 > syntax.MaxDepth {
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the statement nests more than the limit of %d levels", syntax.MaxDepth))
	}
	p := b.path(h, at)
	p.reads(int(pos))
	tenantExpr, err := b.resolveTenant(h, p.Target, at)
	if err != nil {
		return nil, err
	}
	deps := slices.Clone(h.keys)
	if tenantExpr != nil {
		deps = append(deps, tenantExpr)
	}
	keys := h.keys
	relIdent := h.rel.nameIdent()
	enforced := h.link.Enforced
	x := newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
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
		tenantID, err := evalTenantID(p, tenantExpr, relIdent, row, env)
		if err != nil {
			return types.Value{}, err
		}
		targetRow, found, err := env.Queries.Follow(p.Ref(), keyVals, tenantID)
		switch {
		case err != nil:
			return types.Value{}, err
		case !found:
			return types.Null(), missing(enforced, p)
		}
		return targetRow[pos], nil
	}, deps...)
	x.Queries = true
	x.Origin = makeLinkCol(p, opt.None[int]())
	x.Prefetches = appendPrefetch(slices.Clone(h.prefetches), PathPrefetch{
		Path: p,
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
			tid, err := evalTenantID(p, tenantExpr, relIdent, row, env)
			if err != nil {
				return nil, "", false, err
			}
			return keyVals, tid, true, nil
		},
	})
	return x, nil
}

// keyShortcut is the key of an expression that a step to a primary key
// column of the target of an ENFORCED link takes from the keys of the link.
// key is the expression whose value it takes, which is no shortcut itself.
// checks, for a link with a Nullable constituent column, are the
// expressions whose NULL makes it NULL, none of them a shortcut, key among
// them; it is nil for a link without one.
type keyShortcut struct {
	key    *Expr
	checks []*Expr
}

// shortcutKey returns the expression of the type typ that takes the value of
// keys[pkIdx], the keys of an ENFORCED link, and NULL when nullable and one
// of keys is NULL. A run of such steps, as x.l.l.l.id through tables whose
// primary keys link each to the next, never nests: the expression takes
// the value of the key below the run, and checks the flat list of the
// expressions below it, so its evaluation and each walk of its operands
// use a bounded stack and time, however long the run is.
func shortcutKey(typ types.Type, keys []*Expr, pkIdx int, nullable bool) *Expr {
	key := keys[pkIdx]
	if sk, ok := key.shortcut.Get(); ok {
		key = sk.key
	}
	if !nullable {
		x := newExpr(typ, key.eval, key)
		x.shortcut = opt.Some(keyShortcut{key: key})
		return x
	}
	var checks []*Expr
	for _, k := range keys {
		ks := []*Expr{k}
		if sk, ok := k.shortcut.Get(); ok {
			if sk.checks != nil {
				ks = sk.checks
			} else {
				ks = []*Expr{sk.key}
			}
		}
		for _, c := range ks {
			if !slices.Contains(checks, c) {
				checks = append(checks, c)
			}
		}
	}
	x := newExpr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		var out types.Value
		for _, c := range checks {
			v, err := c.eval(row, env)
			if err != nil {
				return types.Value{}, err
			}
			if v.IsNull() {
				return types.Null(), nil
			}
			if c == key {
				out = v
			}
		}
		return out, nil
	}, checks...)
	x.shortcut = opt.Some(keyShortcut{key: key, checks: checks})
	return x
}

// stepLink advances linkHandle h through a further LINK nextLnk defined on
// h.targetDef.
func (b binder) stepLink(h *linkHandle, nextLnk *catalog.Link, at, depth int, sc *scope) (*linkHandle, error) {
	if err := b.rule.path(at); err != nil {
		return nil, err
	}
	nextTargetDef, nextSchema, nextObject, err := b.linkTarget(nextLnk)
	if err != nil {
		return nil, err
	}
	nextFull := nextSchema + "." + nextObject
	if b.rule == nil {
		across, err := b.checkTableAccess(nextTargetDef, nextFull)
		if err != nil {
			return nil, err
		}
		b.readsAcross(across)
	}
	b.recordUsedLink(h.targetDef.ID, nextLnk.ID, h.targetSchema+"."+h.targetObject, nextLnk.Name)
	nextKeys := make([]*Expr, len(nextLnk.Columns))
	nextColPos := make([]catalog.ColPos, len(nextLnk.Columns))
	nextNullable := h.orNull()
	nextLinkNullable := false
	readH := false
	var nextPrefetches []PathPrefetch
	nextPrefetches = append(nextPrefetches, h.prefetches...)
	var prevPath *Path
	for i, colID := range nextLnk.Columns {
		pos, ok := h.targetDef.ColumnIndex(colID)
		if !ok {
			return nil, dberr.Internal(fmt.Errorf("the link %s of table %d references missing column %d", nextLnk.Name, h.targetDef.ID, colID))
		}
		if !h.shortcut(colID).IsSome() {
			readH = true
		}
		x, err := b.linkColumn(h, pos, at, depth, sc)
		if err != nil {
			return nil, err
		}
		nextKeys[i] = x
		nextColPos[i] = pos
		for _, pf := range x.Prefetches {
			nextPrefetches = appendPrefetch(nextPrefetches, pf)
		}
		if lc, ok := x.LinkColumn(); ok && len(lc.Hops) > 0 && lc.Hops[len(lc.Hops)-1].Path != nil {
			prevPath = lc.Hops[len(lc.Hops)-1].Path
		}
		if h.targetDef.Columns[pos].Type.Nullable() {
			nextNullable = true
			nextLinkNullable = true
		}
	}
	nextHops := h.hops
	if readH {
		nextHops++
	}
	nextChain := slices.Clone(h.chain)
	if readH && prevPath != nil && len(nextChain) > 0 {
		nextChain[len(nextChain)-1].Path = prevPath
	}
	nextChain = append(nextChain, LinkHop{
		Link:      nextLnk,
		OriginDef: h.targetDef,
		Target:    b.pathTable(nextTargetDef, nextSchema, nextObject),
		ColPos:    nextColPos,
		Nullable:  nextLinkNullable,
	})
	return &linkHandle{
		rel:          h.rel,
		relScope:     h.relScope,
		relLevel:     h.relLevel,
		originTable:  h.targetSchema + "." + h.targetObject,
		link:         nextLnk,
		targetDef:    nextTargetDef,
		targetSchema: nextSchema,
		targetObject: nextObject,
		pathName:     h.pathName + "." + nextLnk.Name,
		pathIdent:    dberr.Qualified(h.pathIdent, dberr.IdentOf(*nextLnk)),
		hops:         nextHops,
		keys:         nextKeys,
		nullable:     nextNullable,
		tenantExpr:   h.tenantExpr,
		at:           at,
		chain:        nextChain,
		prefetches:   nextPrefetches,
	}, nil
}

// evalTenantID evaluates tenantExpr (when non-nil), the tenant column of the
// row that follows the path p, and validates it as a tenant ID of the tenant
// type of the target of p, which is the tenant type of the row.
func evalTenantID(p *Path, tenantExpr *Expr, relIdent dberr.Ident, row []types.Value, env *Env) (string, error) {
	if tenantExpr == nil {
		return "", nil
	}
	tv, err := tenantExpr.eval(row, env)
	if err != nil {
		return "", err
	}
	id, err := tenant.OfMsg(p.Target.Def.TenantTypeID(), tv, dberr.Sprintf("the tenant column of a row of %s", relIdent))
	if err != nil {
		return "", err
	}
	s, _ := id.Get()
	return s, nil
}

// projectLink compiles a multi-field projection h.(...) starting from a
// linkHandle h. When h is nullable, an unset/NULL link short-circuits the whole
// Struct to NULL without reading the target table. When h is ENFORCED and all
// projected items touch only target primary key columns, no target table read
// or Path is added. A default LINK always reads the target row, and its
// missing row makes the whole Struct NULL.
func (b binder) projectLink(h *linkHandle, items []*syntax.ProjectItem, at, depth int, sc *scope) (*Expr, error) {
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
	pfs := slices.Clone(h.prefetches)
	for _, rp := range compiled.prefetches {
		rp := rp
		pfs = appendPrefetch(pfs, PathPrefetch{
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
	x.Prefetches = pfs
	return x, nil
}

// appendPrefetch appends pf to dst if no entry with the same Path.Index is
// already present.
func appendPrefetch(dst []PathPrefetch, pf PathPrefetch) []PathPrefetch {
	for _, existing := range dst {
		if existing.Path.Index == pf.Path.Index {
			return dst
		}
	}
	return append(dst, pf)
}

func appendRelPrefetch(dst []relPrefetch, pf relPrefetch) []relPrefetch {
	for _, existing := range dst {
		if existing.path.Index == pf.path.Index {
			return dst
		}
	}
	return append(dst, pf)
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
// non-NULL keyVals and (if the projection reads the target table) its targetRow.
type linkItemEval func(keyVals, targetRow, row []types.Value, env *Env) (types.Value, error)

// compileLinkProject compiles items against linkHandle h. The returned eval
// function expects keyVals to be non-NULL values matching h.keys.
func (b binder) compileLinkProject(h *linkHandle, items []*syntax.ProjectItem, at, depth int, sc *scope) (compiledLinkProject, error) {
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
	var relPfs []relPrefetch
	if p != nil {
		relPfs = appendRelPrefetch(relPfs, relPrefetch{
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
		np := np
		relPfs = appendRelPrefetch(relPfs, relPrefetch{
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
		prefetches: relPfs,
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
			if err := checkComputed(account.ValueMemorySize(v), dberr.Sprintf("the projection .(...)"), at); err != nil {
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
func (b binder) compileLinkProjectItem(h *linkHandle, item *syntax.ProjectItem, depth int, sc *scope) (
	typ types.Type, fn linkItemEval, needsRow bool, readAt int, queries bool, tenantExpr *Expr, pfs []itemPrefetch, err error,
) {
	first := item.Parts[0]
	if pos, ok := h.targetDef.ColumnIndexByName(first.Name); ok {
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
		typ, fn, err = b.finishStructItem(colType, baseEval, item.Parts[1:], item.Items, item.Parts[len(item.Parts)-1].At)
		return typ, fn, needsRow, readAt, false, nil, nil, err
	}
	nextLnk, ok := h.targetDef.LinkByName(first.Name)
	if !ok {
		return types.Type{}, nil, false, 0, false, nil, nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(h.targetSchema+"."+h.targetObject), dberr.IdentOf(first)))
	}
	// Resolve a nested link step inside h.(...), where h is guaranteed non-NULL.
	return b.compileNestedLinkProjectItem(h, &nextLnk, item, depth, sc)
}

// compileNestedLinkProjectItem resolves a relative item inside h.(...) whose
// first part names a LINK on h.targetDef. It takes each further step that
// reads no row, a step to an ENFORCED link whose columns are all in the
// primary key of the previous target, in one loop that maps the keys, and
// recurses only at a step that reads a row. It checks the limit of nesting
// before it recurses, so its recursion and its evaluation stay within the
// limit however long the item is.
func (b binder) compileNestedLinkProjectItem(h *linkHandle, nextLnk *catalog.Link, item *syntax.ProjectItem, depth int, sc *scope) (
	typ types.Type, fn linkItemEval, needsRow bool, readAt int, queries bool, tenantExpr *Expr, pfs []itemPrefetch, err error,
) {
	// Extract constituent columns of nextLnk from h's keyVals / targetRow.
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

	// perm maps the keys of child to the keys of nextLnk that keyGetters
	// give. A step that reads no row takes its keys from the keys before it.
	perm := make([]int, len(keyGetters))
	for i := range perm {
		perm[i] = i
	}
	restParts := item.Parts[1:]
	orNull := false
	for len(restParts) > 0 {
		if _, isCol := child.targetDef.ColumnIndexByName(restParts[0].Name); isCol {
			break
		}
		lnk, ok := child.targetDef.LinkByName(restParts[0].Name)
		if !ok || slices.ContainsFunc(lnk.Columns, func(c catalog.ColumnID) bool { return !child.shortcut(c).IsSome() }) {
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
			ft = orNone(ft)
		}
		outPfs := make([]itemPrefetch, 0, len(compiled.prefetches))
		for _, cp := range compiled.prefetches {
			cp := cp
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

	// Continue traversing restParts (and optional item.Items) from child.
	subItem := &syntax.ProjectItem{
		Parts: restParts,
		Items: item.Items,
	}
	ft, subEval, childNeedsRow, childReadAt, childQueries, childTenant, childPfs, err := b.compileLinkProjectItem(child, subItem, depth, sc)
	if err != nil {
		return types.Type{}, nil, false, 0, false, nil, nil, err
	}
	if orNull || child.nullable {
		ft = orNone(ft)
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
		cp := cp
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

// projectStep checks and records a step of an item inside h.(...) to the
// LINK lnk of h.targetDef at the offset at, and returns its handle, whose
// keys come from the item: it has hops row-reading steps before its target,
// and can be NULL when nullable or when lnk is not ENFORCED.
func (b binder) projectStep(h *linkHandle, lnk *catalog.Link, at, hops int, nullable bool) (*linkHandle, error) {
	if err := b.rule.path(at); err != nil {
		return nil, err
	}
	targetDef, schema, object, err := b.linkTarget(lnk)
	if err != nil {
		return nil, err
	}
	if b.rule == nil {
		across, err := b.checkTableAccess(targetDef, schema+"."+object)
		if err != nil {
			return nil, err
		}
		b.readsAcross(across)
	}
	b.recordUsedLink(h.targetDef.ID, lnk.ID, h.targetSchema+"."+h.targetObject, lnk.Name)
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
func (b binder) finishStructItem(baseType types.Type, baseEval linkItemEval, rest []*syntax.Ident, nested []*syntax.ProjectItem, nestedAt int) (types.Type, linkItemEval, error) {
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

// compileStructProject compiles items against a Struct or Nullable(Struct) type t.
// If t is Nullable(Struct(...)), a NULL input short-circuits to NULL and the
// result type is Nullable(Struct(...)).
func compileStructProject(t types.Type, items []*syntax.ProjectItem, at int) (types.Type, func(types.Value, *Env) (types.Value, error), error) {
	if t.Kind() != types.Struct {
		return types.Type{}, nil, mismatch(at, dberr.Sprintf("the projection .(...) takes a LINK path or a Struct, and its operand has the type %s", dberr.IdentOf(t)))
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
		if err := checkComputed(account.ValueMemorySize(out), dberr.Sprintf("the projection .(...)"), at); err != nil {
			return types.Value{}, err
		}
		return out, nil
	}, nil
}

// compileStructProjectItem compiles one item inside a non-NULL Struct projection.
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

// missingTarget returns the REFERENCE_VIOLATION error of the path p, whose
// target has no row of the value of its last LINK.
func missingTarget(p *Path) error {
	originID := qualifiedIdent(p.OriginTable)
	linkID := nameIdent("link", p.LinkName)
	return dberr.NewMsg(reasons.ReferenceViolation, dberr.Sprintf("the path %s reads the row of the table %s that the link %s of the table %s names, and the statement has no such row at this point: it removed the row, or did not write it yet", p.pathIdent, qualifiedIdent(p.Target.Name), linkID, originID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, originID),
		dberr.FieldIdent(reasons.MetadataLink, linkID))
}

// linkTarget returns the definition of the target table of lnk, and the names
// of its namespace and of the table.
func (b binder) linkTarget(lnk *catalog.Link) (*catalog.Table, string, string, error) {
	def, err := b.linkDefinition(lnk.TargetTable)
	if err != nil {
		return nil, "", "", err
	}
	schema := lnk.TargetSchema
	if schema == "" {
		schema = catalog.PublicName
	}
	return def, schema, lnk.TargetName, nil
}

// linkDefinition returns the definition of the target table id of a LINK.
func (b binder) linkDefinition(id catalog.ObjectID) (*catalog.Table, error) {
	if b.rule != nil {
		if t, ok := b.rule.def.table(); ok && t.ID == id {
			return t, nil
		}
	}
	d, found, err := b.catalog.Uses.Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, dberr.Internal(fmt.Errorf("the table %d, which a LINK names, has no definition", id))
	}
	return def, nil
}

// pathTable returns the table def, the target of a path, in the
// TenantScope of the request, as useTable gives a table that a statement
// names.
func (b binder) pathTable(def *catalog.Table, schema, object string) Table {
	return Table{TableRef: catalog.TableRef{Def: def, Name: schema + "." + object, NameIdent: dberr.Qualified(nameIdent("schema", schema), nameIdent("table", object))}, Scoped: b.scope.TenantType.IsSome(), Schema: schema, Object: object, As: object}
}

// path returns the deduplicated Path of the statement for linkHandle h,
// updating First to the earliest SQL offset that reads h's target table.
func (b binder) path(h *linkHandle, at int) *Path {
	for _, p := range b.paths {
		if p.At == h.rel.at && p.Name == h.pathName {
			p.First = min(p.First, at)
			b.addPathGate(p)
			return p
		}
	}
	p := &Path{
		Index:       len(b.paths),
		Name:        h.pathName,
		pathIdent:   h.pathIdent,
		At:          h.rel.at,
		First:       at,
		Hops:        h.hops + 1,
		Target:      b.pathTable(h.targetDef, h.targetSchema, h.targetObject),
		OriginTable: h.originTable,
		LinkName:    h.link.Name,
		Key:         h.link.TargetKeyOf(),
	}
	b.addPathGate(p)
	b.paths = append(b.paths, p)
	return p
}

func (b binder) addPathGate(p *Path) {
	if b.pathGates == nil {
		b.pathGates = map[*Path][]gate{}
	}
	b.pathGates[p] = append(b.pathGates[p], b.gate())
}

// reads records that the statement reads the column at the position pos of
// the target of p through p, or every column for a negative pos.
func (p *Path) reads(pos int) {
	switch {
	case p.AllColumns:
	case pos < 0:
		p.AllColumns, p.Columns = true, nil
	case !slices.Contains(p.Columns, pos):
		p.Columns = append(p.Columns, pos)
	}
}
