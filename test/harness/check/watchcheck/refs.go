package watchcheck

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func objectRefFromName(on *syntax.ObjectName) ObjectRef {
	schema := catalog.PublicName
	if on.Schema != nil && on.Schema.Name != "" {
		schema = on.Schema.Name
	}
	return ObjectRef{Schema: schema, Name: on.Name.Name}
}

func objectRefFromArg(arg syntax.Expr) (ObjectRef, bool) {
	col, ok := arg.(*syntax.ColumnRef)
	if !ok || len(col.Parts) == 0 || len(col.Parts) > 2 {
		return ObjectRef{}, false
	}
	if len(col.Parts) == 2 {
		return ObjectRef{Schema: col.Parts[0].Name, Name: col.Parts[1].Name}, true
	}
	return ObjectRef{Schema: catalog.PublicName, Name: col.Parts[0].Name}, true
}

func lookupNameTarget(pt TimelinePoint, hasPt bool, refPt TimelinePoint, hasRef bool, ref ObjectRef) (catalog.NameTarget, bool) {
	lookupIn := func(p TimelinePoint) (catalog.NameTarget, bool) {
		nsID, ok := p.nsIDs[ref.Schema]
		if !ok {
			if ref.Schema == catalog.PublicName {
				nsID = catalog.PublicID
			} else {
				return catalog.NameTarget{}, false
			}
		}
		nt, found := p.namesAfter[QualifiedName{Namespace: nsID, Name: ref.Name}]
		return nt, found
	}
	if hasPt {
		if nt, ok := lookupIn(pt); ok {
			return nt, true
		}
	}
	if hasRef {
		return lookupIn(refPt)
	}
	return catalog.NameTarget{}, false
}

func lookupDescriptor(pt TimelinePoint, hasPt bool, refPt TimelinePoint, hasRef bool, id ids.ObjectID) (catalog.Descriptor, bool) {
	if hasPt {
		if d, ok := pt.descsAfter[id]; ok {
			return d, true
		}
	}
	if hasRef {
		d, ok := refPt.descsAfter[id]
		return d, ok
	}
	return nil, false
}

func lookupNSID(pt TimelinePoint, hasPt bool, refPt TimelinePoint, hasRef bool, schema string) (ids.ObjectID, bool) {
	if schema == "" || schema == catalog.PublicName {
		return catalog.PublicID, true
	}
	if hasPt {
		if id, ok := pt.nsIDs[schema]; ok {
			return id, true
		}
	}
	if hasRef {
		if id, ok := refPt.nsIDs[schema]; ok {
			return id, true
		}
	}
	return 0, false
}

// ResolveQueryRefs resolves all objects referenced by sqlText against the
// catalog state at (sid, atLSN, refLSN), including multi-hop LINK targets,
// subqueries inside every clause (WITH, SELECT, FROM, WHERE, GROUP BY, HAVING,
// ORDER BY, ORDER BY SWITCH, LIMIT), streams, scheduled_events, and
// dead_letters.
func ResolveQueryRefs(sqlText string, tl *RawTimeline, sid ids.ShardID, atLSN logentry.LSN, refLSN opt.Val[logentry.LSN]) (ResolvedRefs, error) {
	parsed, perr := syntax.Parse(sqlText)
	if perr != nil {
		return ResolvedRefs{}, perr
	}
	q, ok := parsed.Statement.(*syntax.Query)
	if !ok {
		return ResolvedRefs{}, errors.New("watch query is not a SELECT statement")
	}
	pt, hasPt, refPt, hasRef := mergedCatalogAt(tl, sid, atLSN, refLSN)
	refs := ResolvedRefs{
		Qualified: map[QualifiedName]bool{},
		ObjectIDs: map[ids.ObjectID]bool{},
	}
	seenRef := map[ObjectRef]bool{}
	addRef := func(ref ObjectRef) (catalog.NameTarget, bool) {
		if ref.Schema == "" {
			ref.Schema = catalog.PublicName
		}
		if !seenRef[ref] {
			seenRef[ref] = true
			refs.Names = append(refs.Names, ref)
		}
		if nsID, ok := lookupNSID(pt, hasPt, refPt, hasRef, ref.Schema); ok {
			refs.Qualified[QualifiedName{Namespace: nsID, Name: ref.Name}] = true
		}
		nt, found := lookupNameTarget(pt, hasPt, refPt, hasRef, ref)
		if !found {
			return catalog.NameTarget{}, false
		}
		refs.ObjectIDs[nt.ID] = true
		d, hasD := lookupDescriptor(pt, hasPt, refPt, hasRef, nt.ID)
		if !hasD {
			return nt, true
		}
		switch desc := d.(type) {
		case *catalog.Table:
			if desc.Shared {
				refs.ReadsShared = true
			}
		case *catalog.Consumer:
			refs.ObjectIDs[desc.Stream] = true
		case *catalog.Namespace, *catalog.NominalType, *catalog.Stream, *catalog.Queue, *catalog.Schedule, *catalog.Event:
		}
		return nt, true
	}

	followLinkRef := func(col *syntax.ColumnRef, aliases map[string]*catalog.Table, defaultTbl *catalog.Table) {
		if col == nil || len(col.Parts) < 2 {
			return
		}
		var cur *catalog.Table
		start := 0
		if t, ok := aliases[col.Parts[0].Name]; ok {
			cur = t
			start = 1
		} else if defaultTbl != nil {
			cur = defaultTbl
			start = 0
		}
		for _, part := range col.Parts[start:] {
			if cur == nil {
				return
			}
			var next *catalog.Table
			for _, lnk := range cur.Links {
				if lnk.Name == part.Name {
					refs.ObjectIDs[lnk.TargetTable] = true
					schema := lnk.TargetSchema
					if schema == "" {
						schema = catalog.PublicName
					}
					addRef(ObjectRef{Schema: schema, Name: lnk.TargetName})
					if d, ok := lookupDescriptor(pt, hasPt, refPt, hasRef, lnk.TargetTable); ok {
						if tbl, ok := d.(*catalog.Table); ok {
							next = tbl
							if tbl.Shared {
								refs.ReadsShared = true
							}
						}
					}
					break
				}
			}
			cur = next
		}
	}

	var walkQuery func(*syntax.Query, map[string]*catalog.Table)
	walkExprs := func(root syntax.Node, aliases map[string]*catalog.Table, defaultTbl *catalog.Table) {
		if root == nil {
			return
		}
		syntax.Walk(root, func(n syntax.Node) syntax.WalkAction {
			switch x := n.(type) {
			case *syntax.Query:
				if x != root {
					walkQuery(x, aliases)
					return syntax.WalkSkip
				}
			case *syntax.ColumnRef:
				followLinkRef(x, aliases, defaultTbl)
			}
			return syntax.WalkContinue
		})
	}

	walkQuery = func(cur *syntax.Query, outerAliases map[string]*catalog.Table) {
		if cur == nil {
			return
		}
		for _, cte := range cur.With {
			walkQuery(cte.Query, outerAliases)
		}
		combinedAliases := maps.Clone(outerAliases)
		if combinedAliases == nil {
			combinedAliases = map[string]*catalog.Table{}
		}
		var lastDefault *catalog.Table
		for _, sel := range cur.Selects {
			aliases := maps.Clone(outerAliases)
			if aliases == nil {
				aliases = map[string]*catalog.Table{}
			}
			var defaultTbl *catalog.Table
			if sel.From != nil {
				switch s := sel.From.First.(type) {
				case *syntax.TableName:
					if s.Name != nil && s.Name.Name != nil {
						ref := objectRefFromName(s.Name)
						nt, found := addRef(ref)
						if found {
							if d, hasD := lookupDescriptor(pt, hasPt, refPt, hasRef, nt.ID); hasD {
								if tbl, isTbl := d.(*catalog.Table); isTbl {
									defaultTbl = tbl
									lastDefault = tbl
									aliases[ref.Name] = tbl
									combinedAliases[ref.Name] = tbl
									if s.Alias != nil {
										aliases[s.Alias.Name] = tbl
										combinedAliases[s.Alias.Name] = tbl
									}
								}
							}
						}
					}
				case *syntax.TableFunc:
					if s.Name != nil {
						fn := strings.ToLower(s.Name.Name)
						if (fn == "scheduled_events" || fn == "dead_letters") && len(s.Args) > 0 {
							if ref, ok := objectRefFromArg(s.Args[0]); ok {
								addRef(ref)
							}
						} else {
							for _, arg := range s.Args {
								walkExprs(arg, aliases, defaultTbl)
							}
						}
					}
				}
				if sel.From.Unnest != nil {
					for _, arg := range sel.From.Unnest.Args {
						walkExprs(arg, aliases, defaultTbl)
					}
				}
			}
			for _, it := range sel.Items {
				walkExprs(it.Expr, aliases, defaultTbl)
			}
			walkExprs(sel.Where, aliases, defaultTbl)
			for _, g := range sel.GroupBy {
				walkExprs(g, aliases, defaultTbl)
			}
			walkExprs(sel.Having, aliases, defaultTbl)
		}
		for _, ord := range cur.OrderBy {
			walkExprs(ord.Expr, combinedAliases, lastDefault)
		}
		if cur.OrderSwitch != nil {
			for _, br := range cur.OrderSwitch.Branches {
				for _, ord := range br.OrderBy {
					walkExprs(ord.Expr, combinedAliases, lastDefault)
				}
			}
		}
		walkExprs(cur.Limit, combinedAliases, lastDefault)
	}

	walkQuery(q, nil)
	slices.SortFunc(refs.Names, func(a, b ObjectRef) int {
		if c := cmp.Compare(a.Schema, b.Schema); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return refs, nil
}

// TouchMatchesRefs reports whether pt mutated any object ID or exact
// (namespace ID, name) belonging to refs.
func (pt TimelinePoint) TouchMatchesRefs(refs ResolvedRefs, knownNameIDs map[QualifiedName][]ids.ObjectID) bool {
	if pt.NonResultOnly {
		return false
	}
	for _, id := range slices.Sorted(maps.Keys(refs.ObjectIDs)) {
		if pt.TouchedObjects[id] {
			return true
		}
	}
	for _, qn := range slices.SortedFunc(maps.Keys(refs.Qualified), compareQualifiedName) {
		if pt.TouchedNames[qn] {
			return true
		}
		for _, id := range knownNameIDs[qn] {
			if pt.TouchedObjects[id] {
				return true
			}
		}
	}
	return false
}
