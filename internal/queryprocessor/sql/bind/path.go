package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// pathKey identifies a deduplicated Path within one statement bind pass.
type pathKey struct {
	at   int
	name string
}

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
	RelOffset int
	RelAt     int
	Hops      []LinkHop
	ColPos    catalog.ColPos
	Key       opt.Val[int]
}

// DirectLocalPos returns the local column position in the origin table when lc
// is a 1-hop key-shortcut link column whose nullability cannot diverge from
// that local column.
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

// prefetchSet deduplicates PathPrefetch entries by Path.Index in O(1).
type prefetchSet struct {
	list []PathPrefetch
	seen map[int]bool
}

func newPrefetchSet(initial []PathPrefetch) prefetchSet {
	seen := make(map[int]bool, len(initial))
	list := make([]PathPrefetch, 0, len(initial))
	for _, pf := range initial {
		if seen[pf.Path.Index] {
			continue
		}
		seen[pf.Path.Index] = true
		list = append(list, pf)
	}
	return prefetchSet{list: list, seen: seen}
}

func (s *prefetchSet) add(pf PathPrefetch) {
	if s.seen[pf.Path.Index] {
		return
	}
	s.seen[pf.Path.Index] = true
	s.list = append(s.list, pf)
}

// relPrefetchSet deduplicates relPrefetch entries by path.Index in O(1).
type relPrefetchSet struct {
	list []relPrefetch
	seen map[int]bool
}

func newRelPrefetchSet() relPrefetchSet {
	return relPrefetchSet{seen: map[int]bool{}}
}

func (s *relPrefetchSet) add(pf relPrefetch) {
	if s.seen[pf.path.Index] {
		return
	}
	s.seen[pf.path.Index] = true
	s.list = append(s.list, pf)
}

// linkHandle represents a resolved LINK step in a path or projection, before a
// target column, further LINK, or multi-field projection .(...) is chosen.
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

func (h *linkHandle) orNull() bool { return h.nullable || !h.link.Enforced }

func missing(enforced bool, p *Path) error {
	if enforced {
		return missingTarget(p)
	}
	return nil
}

func (s *scope) nesting(depth int) int {
	for sc := s; sc != nil && sc.level != nil; sc = sc.parent {
		depth += sc.level.items
	}
	return depth
}

func bareLinkError(h *linkHandle) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the link %s at the offset %d is not a value; follow it with .<column>, .<link>, or .(...)", h.pathIdent, h.at))
}

func (b pathBinder) startLink(defScope *scope, lvl int, rel *relation, lnk *catalog.Link, at int) (*linkHandle, error) {
	if rel.asyncEvent {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("RETURNING of EMIT ASYNC INTO at the offset %d follows the LINK %s of the event, whose rows are in the partition of the receiver; read them in a transaction of the receiver", at, dberr.IdentOf(*lnk)))
	}
	if err := b.s.ec.rule.path(at); err != nil {
		return nil, err
	}
	targetDef, targetSchema, targetObject, err := b.linkTarget(lnk)
	if err != nil {
		return nil, err
	}
	targetFull := targetSchema + "." + targetObject
	if b.s.ec.rule == nil {
		across, err := stmtBinder(b).checkTableAccess(targetDef, targetFull)
		if err != nil {
			return nil, err
		}
		b.s.out.readsAcross(across)
	}
	switch {
	case rel.table != nil:
		b.s.out.recordUsedLink(rel.table.ID, lnk.ID, rel.schema+"."+rel.object, lnk.Name)
	case rel.events != nil:
		b.s.out.recordUsedLink(rel.eventsID, lnk.ID, rel.eventsName, lnk.Name)
	}
	keys := make([]*Expr, len(lnk.Columns))
	colPos := make([]catalog.ColPos, len(lnk.Columns))
	nullable := false
	for i, colID := range lnk.Columns {
		cp, slot, ok := rel.linkColumn(colID)
		if !ok {
			return nil, dberr.Internal(fmt.Errorf("the link %s of %s.%s references missing column %d", lnk.Name, rel.schema, rel.object, colID))
		}
		x, err := defScope.read(columnRef{rel: rel, pos: slot}, lvl, at, b.s.ec.optional)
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

func (b pathBinder) resolveTenant(h *linkHandle, target Table, at int) (*Expr, error) {
	if !target.EveryTenant() {
		return nil, nil
	}
	if h.tenantExpr != nil {
		return h.tenantExpr, nil
	}
	if h.rel.tenant <= 0 {
		return nil, dberr.Internal(fmt.Errorf("the path %s reads the TENANT KEY table %s across tenants from a relation without a tenant column", h.pathName, target.Name))
	}
	txExpr, err := h.relScope.read(columnRef{rel: h.rel, pos: h.rel.tenant - 1}, h.relLevel, at, b.s.ec.optional)
	if err != nil {
		return nil, err
	}
	h.tenantExpr = txExpr
	return txExpr, nil
}

func (b pathBinder) followLinkStep(h *linkHandle, name *syntax.Ident, depth int, sc *scope) (*Expr, *linkHandle, error) {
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

func (b pathBinder) linkColumn(h *linkHandle, pos catalog.ColPos, at, depth int, sc *scope) (*Expr, error) {
	col := h.targetDef.Columns[pos]
	typ := col.Type
	if h.orNull() {
		typ = typerule.OrNone(typ)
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
	pfs := newPrefetchSet(h.prefetches)
	pfs.add(PathPrefetch{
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
	x.Prefetches = pfs.list
	return x, nil
}

type keyShortcut struct {
	key    *Expr
	checks []*Expr
}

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

func (b pathBinder) stepLink(h *linkHandle, nextLnk *catalog.Link, at, depth int, sc *scope) (*linkHandle, error) {
	if err := b.s.ec.rule.path(at); err != nil {
		return nil, err
	}
	nextTargetDef, nextSchema, nextObject, err := b.linkTarget(nextLnk)
	if err != nil {
		return nil, err
	}
	nextFull := nextSchema + "." + nextObject
	if b.s.ec.rule == nil {
		across, err := stmtBinder(b).checkTableAccess(nextTargetDef, nextFull)
		if err != nil {
			return nil, err
		}
		b.s.out.readsAcross(across)
	}
	b.s.out.recordUsedLink(h.targetDef.ID, nextLnk.ID, h.targetSchema+"."+h.targetObject, nextLnk.Name)
	nextKeys := make([]*Expr, len(nextLnk.Columns))
	nextColPos := make([]catalog.ColPos, len(nextLnk.Columns))
	nextNullable := h.orNull()
	nextLinkNullable := false
	readH := false
	nextPrefetches := newPrefetchSet(h.prefetches)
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
			nextPrefetches.add(pf)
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
		prefetches:   nextPrefetches.list,
	}, nil
}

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

func missingTarget(p *Path) error {
	originID := qualifiedIdent(p.OriginTable)
	linkID := nameIdent("link", p.LinkName)
	return dberr.NewMsg(reasons.ReferenceViolation, dberr.Sprintf("the path %s reads the row of the table %s that the link %s of the table %s names, and the statement has no such row at this point: it removed the row, or did not write it yet", p.pathIdent, qualifiedIdent(p.Target.Name), linkID, originID),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, originID),
		dberr.FieldIdent(reasons.MetadataLink, linkID))
}

func (b pathBinder) linkTarget(lnk *catalog.Link) (*catalog.Table, string, string, error) {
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

func (b pathBinder) linkDefinition(id catalog.ObjectID) (*catalog.Table, error) {
	if b.s.ec.rule != nil {
		if t, ok := b.s.ec.rule.def.table(); ok && t.ID == id {
			return t, nil
		}
	}
	d, found, err := b.s.cfg.catalog.Uses.Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, dberr.Internal(fmt.Errorf("the table %d, which a LINK names, has no definition", id))
	}
	return def, nil
}

func (b pathBinder) pathTable(def *catalog.Table, schema, object string) Table {
	return Table{TableRef: catalog.TableRef{Def: def, Name: schema + "." + object, NameIdent: dberr.Qualified(nameIdent("schema", schema), nameIdent("table", object))}, Scoped: b.s.cfg.scope.TenantType.IsSome(), Schema: schema, Object: object, As: object}
}

func (g *passGates) addPathGate(p *Path, ec exprCtx) {
	if g.pathGates == nil {
		g.pathGates = map[*Path][]gate{}
	}
	g.pathGates[p] = append(g.pathGates[p], gateOf(ec))
}

func (b pathBinder) path(h *linkHandle, at int) *Path {
	key := pathKey{at: h.rel.at, name: h.pathName}
	if p, ok := b.s.pass.pathByKey[key]; ok {
		p.First = min(p.First, at)
		b.s.pass.addPathGate(p, b.s.ec)
		return p
	}
	p := &Path{
		Index:       len(b.s.out.paths),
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
	if b.s.pass.pathByKey == nil {
		b.s.pass.pathByKey = map[pathKey]*Path{}
	}
	b.s.pass.pathByKey[key] = p
	b.s.pass.addPathGate(p, b.s.ec)
	b.s.out.paths = append(b.s.out.paths, p)
	return p
}

func (p *Path) reads(pos int) {
	switch {
	case p.AllColumns:
	case pos < 0:
		p.AllColumns, p.Columns = true, nil
	case !slices.Contains(p.Columns, pos):
		p.Columns = append(p.Columns, pos)
	}
}
