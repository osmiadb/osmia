package watchcheck

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type EventRow struct {
	EventID   [16]byte
	Seq       ids.StreamSeq
	VisibleAt ids.EpochMicros
	DLQAt     ids.EpochMicros
	Tenant    keyspace.Tenant
}

// VisibleStreamEvents returns visible stream events for (streamID, tenant)
// reconstructed from raw-WAL stream_event keys at pt, accounting for
// visible_at promotion and max_age expiry deletions.
func (pt TimelinePoint) VisibleStreamEvents(streamID ids.ObjectID, tn keyspace.Tenant, nowMicros ids.EpochMicros) []EventRow {
	var out []EventRow
	for _, k := range slices.Sorted(maps.Keys(pt.kvAfter)) {
		v := pt.kvAfter[k]
		kb := []byte(k)
		sid, kt, visAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(kb)
		if err != nil || sid != streamID || kt != tn || visAt > nowMicros {
			continue
		}
		evID, err := streamkey.DecodeStreamEventIDValue(v)
		if err != nil {
			continue
		}
		out = append(out, EventRow{EventID: evID, Seq: seq, VisibleAt: visAt, Tenant: kt})
	}
	slices.SortFunc(out, func(a, b EventRow) int {
		if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
			return c
		}
		return bytes.Compare(a.EventID[:], b.EventID[:])
	})
	return out
}

// ScheduledStreamEvents returns pending scheduled events for (streamID, tenant)
// reconstructed from raw-WAL scheduled stream_event keys at pt.
func (pt TimelinePoint) ScheduledStreamEvents(streamID ids.ObjectID, tn keyspace.Tenant) []EventRow {
	var out []EventRow
	for _, k := range slices.Sorted(maps.Keys(pt.kvAfter)) {
		v := pt.kvAfter[k]
		kb := []byte(k)
		sid, kt, visAt, seq, err := streamkey.DecodeStreamSchedByTimeKey(kb)
		if err != nil || sid != streamID || kt != tn {
			continue
		}
		evID, err := streamkey.DecodeStreamEventIDValue(v)
		if err != nil {
			continue
		}
		out = append(out, EventRow{EventID: evID, Seq: seq, VisibleAt: visAt, Tenant: kt})
	}
	slices.SortFunc(out, func(a, b EventRow) int {
		if c := cmp.Compare(a.VisibleAt, b.VisibleAt); c != 0 {
			return c
		}
		return bytes.Compare(a.EventID[:], b.EventID[:])
	})
	return out
}

// DeadLetterEvents returns live DLQ events for (consumerID, tenant)
// reconstructed from raw-WAL consumer_state DLQ keys at pt (reflecting DLQ
// dead_letter_max_age expiry deletions).
func (pt TimelinePoint) DeadLetterEvents(consumerID ids.ObjectID, tn keyspace.Tenant) []EventRow {
	var out []EventRow
	for _, k := range slices.Sorted(maps.Keys(pt.kvAfter)) {
		kb := []byte(k)
		cid, kt, dlqAt, evID, err := consumerkey.DecodeConsumerDLQKey(kb)
		if err != nil || cid != consumerID || kt != tn {
			continue
		}
		out = append(out, EventRow{EventID: evID, DLQAt: dlqAt, Tenant: kt})
	}
	slices.SortFunc(out, func(a, b EventRow) int {
		if c := cmp.Compare(a.DLQAt, b.DLQAt); c != 0 {
			return c
		}
		return bytes.Compare(a.EventID[:], b.EventID[:])
	})
	return out
}

// PageWindow evaluates one deterministic page window over ordered rows using
// pageSize and an integer offset pageToken (empty token means offset 0).
func PageWindow[T any](rows []T, pageSize uint32, pageToken string) (window []T, nextToken string, err error) {
	if pageSize == 0 {
		return slices.Clone(rows), "", nil
	}
	offset := 0
	if pageToken != "" {
		n, perr := strconv.Atoi(pageToken)
		if perr != nil || n < 0 || n > len(rows) {
			return nil, "", fmt.Errorf("invalid page_token %q for %d rows", pageToken, len(rows))
		}
		offset = n
	}
	end := min(offset+int(pageSize), len(rows))
	if end < len(rows) {
		nextToken = strconv.Itoa(end)
	}
	return slices.Clone(rows[offset:end]), nextToken, nil
}

// UnnestRows evaluates a 2-item FROM <base>, unnest(<arrayCol>) projection over
// baseRows, returning one expanded row per array element (preserving baseCol).
func UnnestRows(baseRows []map[string]history.Value, baseCol, arrayCol, outElemCol string) ([]map[string]history.Value, error) {
	var out []map[string]history.Value
	for i, row := range baseRows {
		arrVal, ok := row[arrayCol]
		if !ok || arrVal.Null {
			continue
		}
		if arrVal.Array == nil {
			return nil, fmt.Errorf("row %d column %q is not an array", i, arrayCol)
		}
		for _, elem := range *arrVal.Array {
			out = append(out, map[string]history.Value{
				baseCol:    row[baseCol],
				outElemCol: elem,
			})
		}
	}
	return out, nil
}

// EvalModelQuery evaluates a table, link, SHARED, subquery, or ORDER BY SWITCH
// SELECT query via sqlmodel and explicitly fails on sqlmodel.NotRunForm so
// unmodeled forms are never credited as semantic passes.
func EvalModelQuery(cat *sqlmodel.Catalog, state *sqlmodel.State, tenant string, layout sqlmodel.TenantLayout, sqlText string, params []history.Value, pageSize uint32, pageToken string) ([][]history.Value, error) {
	parsed, perr := syntax.Parse(sqlText)
	if perr != nil {
		return nil, fmt.Errorf("parse query %q: %w", sqlText, perr)
	}
	bound, err := sqlmodel.Bind(cat, parsed.Statement, params)
	if err != nil {
		if sqlmodel.NotRun(err) {
			return nil, fmt.Errorf("eventpage refused unmodeled sqlmodel form (Bind): %w", err)
		}
		return nil, err
	}
	tx := sqlmodel.NewTx(state, tenant, layout, sqlmodel.TxOptions{})
	if pageSize > 0 {
		pg, err := tx.Page(bound)
		if err != nil {
			if sqlmodel.NotRun(err) {
				return nil, fmt.Errorf("eventpage refused unmodeled sqlmodel form (Page): %w", err)
			}
			return nil, err
		}
		win, _, err := PageWindow(pg.Rows, pageSize, pageToken)
		if err != nil {
			return nil, err
		}
		out := make([][]history.Value, len(win))
		for i, r := range win {
			out[i] = r.Values
		}
		return out, nil
	}
	res, err := tx.Run(bound)
	if err != nil {
		if sqlmodel.NotRun(err) {
			return nil, fmt.Errorf("eventpage refused unmodeled sqlmodel form (Run): %w", err)
		}
		return nil, err
	}
	return res.Rows, nil
}

type evalMode uint8

const (
	evalModeRows evalMode = iota + 1
	evalModeEvents
)

type evalResult struct {
	mode    evalMode
	ordered bool
	rows    [][]history.Value
	events  []EventRow
}

var errNonPublicEval = errors.New("watchcheck: non-public namespace table evaluation is unsupported by sqlmodel")

func evalResultsEqual(a, b evalResult) bool {
	if a.mode != b.mode {
		return false
	}
	if a.mode == evalModeEvents {
		return slices.Equal(a.events, b.events)
	}
	if a.ordered {
		if len(a.rows) != len(b.rows) {
			return false
		}
		for i := range a.rows {
			if history.RowText(a.rows[i]) != history.RowText(b.rows[i]) {
				return false
			}
		}
		return true
	}
	return CompareSortedRows(a.rows, b.rows)
}

func mergedCatalogAt(tl *RawTimeline, sid ids.ShardID, atLSN logentry.LSN, refLSN opt.Val[logentry.LSN]) (pt TimelinePoint, hasPt bool, refPt TimelinePoint, hasRef bool) {
	pt, hasPt = tl.PointAt(sid, atLSN)
	if rLSN, ok := refLSN.Get(); ok {
		refPt, hasRef = tl.PointAt(shardmap.GlobalID, rLSN)
	} else if sid == shardmap.GlobalID {
		refPt, hasRef = pt, hasPt
	}
	return pt, hasPt, refPt, hasRef
}

func buildEvalState(pt TimelinePoint, hasPt bool, refPt TimelinePoint, hasRef bool, layout sqlmodel.TenantLayout) (*sqlmodel.Catalog, *sqlmodel.State, error) {
	cat := sqlmodel.NewCatalog(layout)
	registerTables := func(p TimelinePoint, sharedOnly bool) error {
		for _, qn := range slices.SortedFunc(maps.Keys(p.namesAfter), func(a, b QualifiedName) int {
			if c := cmp.Compare(a.Namespace, b.Namespace); c != 0 {
				return c
			}
			return cmp.Compare(a.Name, b.Name)
		}) {
			if qn.Namespace != catalog.PublicID {
				continue
			}
			nt := p.namesAfter[qn]
			if nt.Kind != catalog.KindTable {
				continue
			}
			tbl, ok := p.descsAfter[nt.ID].(*catalog.Table)
			if !ok {
				continue
			}
			if sharedOnly && !tbl.Shared {
				continue
			}
			if _, exists := cat.Table(qn.Name); exists {
				continue
			}
			if err := cat.PutTable(qn.Name, tbl); err != nil {
				return err
			}
		}
		return nil
	}
	if hasPt {
		if err := registerTables(pt, false); err != nil {
			return nil, nil, err
		}
	}
	if hasRef {
		if err := registerTables(refPt, true); err != nil {
			return nil, nil, err
		}
	}
	st := sqlmodel.NewState(cat)
	loadRows := func(p TimelinePoint, sharedOnly bool) error {
		for _, k := range slices.Sorted(maps.Keys(p.kvAfter)) {
			kb := []byte(k)
			kind, ok := keys.KindOf(kb)
			if !ok || kind != keys.TableRow {
				continue
			}
			oid, _, _, err := tablekey.DecodeTableRowPrefix(kb, 0)
			if err != nil {
				continue
			}
			tbl, _, exists := cat.TableByID(oid)
			if !exists {
				continue
			}
			if sharedOnly != tbl.Shared {
				continue
			}
			typed, err := codec.Table{TableRef: catalog.TableRef{Def: tbl}}.DecodeRow(kb, p.kvAfter[k])
			if err != nil {
				return fmt.Errorf("decode row of table %d: %w", tbl.ID, err)
			}
			vals := make([]history.Value, len(typed))
			for i, v := range typed {
				vals[i], err = sqlmodel.ValueOf(v, tbl.Columns[i].Type)
				if err != nil {
					return fmt.Errorf("convert column %q of table %d: %w", tbl.Columns[i].Name, tbl.ID, err)
				}
			}
			if err := st.Put(tbl.ID, vals); err != nil {
				return err
			}
		}
		return nil
	}
	if hasPt {
		if err := loadRows(pt, false); err != nil {
			return nil, nil, err
		}
	}
	if hasRef {
		if err := loadRows(refPt, true); err != nil {
			return nil, nil, err
		}
	}
	return cat, st, nil
}

// EvalWatchQuery evaluates a Watch SELECT query at (sid, atLSN, refLSN) against
// RawTimeline using VisibleStreamEvents, ScheduledStreamEvents,
// DeadLetterEvents, UnnestRows, PageWindow, and sqlmodel.
func EvalWatchQuery(
	tl *RawTimeline,
	sid ids.ShardID,
	atLSN logentry.LSN,
	refLSN opt.Val[logentry.LSN],
	layout sqlmodel.TenantLayout,
	tenantKey opt.Val[keyspace.Tenant],
	tenantRef string,
	sqlText string,
	params []history.Value,
	pageSize uint32,
	pageToken string,
	nowMicros opt.Val[ids.EpochMicros],
) (evalResult, error) {
	parsed, perr := syntax.Parse(sqlText)
	if perr != nil {
		return evalResult{}, fmt.Errorf("parse query %q: %w", sqlText, perr)
	}
	q, ok := parsed.Statement.(*syntax.Query)
	if !ok {
		return evalResult{}, errors.New("watch query is not a SELECT statement")
	}
	pt, hasPt, refPt, hasRef := mergedCatalogAt(tl, sid, atLSN, refLSN)
	kt := keyspace.NoTenant()
	if k, ok := tenantKey.Get(); ok {
		kt = k
	}
	evalNow := ids.EpochMicrosOf(pt.LeaderTime)
	if n, ok := nowMicros.Get(); ok {
		evalNow = n
	}
	ordered := len(q.OrderBy) > 0 || q.OrderSwitch != nil
	if len(q.Selects) == 1 && q.Selects[0].From != nil {
		sel := q.Selects[0]
		switch src := sel.From.First.(type) {
		case *syntax.TableFunc:
			if src.Name != nil && len(src.Args) > 0 {
				fnName := strings.ToLower(src.Name.Name)
				if fnName == "scheduled_events" || fnName == "dead_letters" {
					objRef, ok := objectRefFromArg(src.Args[0])
					if !ok {
						return evalResult{}, fmt.Errorf("table function %s has invalid object argument", fnName)
					}
					nt, found := lookupNameTarget(pt, hasPt, refPt, hasRef, objRef)
					if !found {
						return evalResult{}, fmt.Errorf("object %s.%s not found at LSN %d", objRef.Schema, objRef.Name, atLSN)
					}
					var evs []EventRow
					if fnName == "scheduled_events" {
						evs = pt.ScheduledStreamEvents(nt.ID, kt)
					} else {
						evs = pt.DeadLetterEvents(nt.ID, kt)
					}
					win, _, err := PageWindow(evs, pageSize, pageToken)
					if err != nil {
						return evalResult{}, err
					}
					return evalResult{mode: evalModeEvents, ordered: ordered, events: win}, nil
				}
			}
		case *syntax.TableName:
			if hasPt && src.Name != nil && src.Name.Name != nil {
				objRef := objectRefFromName(src.Name)
				if objRef.Schema != catalog.PublicName {
					if nt, found := lookupNameTarget(pt, hasPt, refPt, hasRef, objRef); found && (nt.Kind == catalog.KindStream || nt.Kind == catalog.KindQueue) {
						evs := pt.VisibleStreamEvents(nt.ID, kt, evalNow)
						win, _, err := PageWindow(evs, pageSize, pageToken)
						if err != nil {
							return evalResult{}, err
						}
						return evalResult{mode: evalModeEvents, ordered: ordered, events: win}, nil
					}
					return evalResult{}, errNonPublicEval
				}
				if nt, found := lookupNameTarget(pt, hasPt, refPt, hasRef, objRef); found && (nt.Kind == catalog.KindStream || nt.Kind == catalog.KindQueue) {
					evs := pt.VisibleStreamEvents(nt.ID, kt, evalNow)
					win, _, err := PageWindow(evs, pageSize, pageToken)
					if err != nil {
						return evalResult{}, err
					}
					return evalResult{mode: evalModeEvents, ordered: ordered, events: win}, nil
				}
				if sel.From.Unnest != nil && len(sel.From.Unnest.Args) > 0 {
					return evalBaseUnnest(pt, hasPt, refPt, hasRef, layout, tenantRef, objRef, sel, ordered, pageSize, pageToken)
				}
			}
		}
	}
	cat, st, err := buildEvalState(pt, hasPt, refPt, hasRef, layout)
	if err != nil {
		return evalResult{}, err
	}
	rows, err := EvalModelQuery(cat, st, tenantRef, layout, sqlText, params, pageSize, pageToken)
	if err != nil {
		return evalResult{}, err
	}
	return evalResult{mode: evalModeRows, ordered: ordered, rows: rows}, nil
}

func evalBaseUnnest(
	pt TimelinePoint, hasPt bool,
	refPt TimelinePoint, hasRef bool,
	layout sqlmodel.TenantLayout,
	tenantRef string,
	baseRef ObjectRef,
	sel *syntax.Select,
	ordered bool,
	pageSize uint32,
	pageToken string,
) (evalResult, error) {
	cat, st, err := buildEvalState(pt, hasPt, refPt, hasRef, layout)
	if err != nil {
		return evalResult{}, err
	}
	tbl, ok := cat.Table(baseRef.Name)
	if !ok {
		return evalResult{}, fmt.Errorf("base table %s not found for unnest evaluation", baseRef.Name)
	}
	rawRows, err := st.Rows(tbl.ID, tenantRef)
	if err != nil {
		return evalResult{}, err
	}
	baseMaps := make([]map[string]history.Value, len(rawRows))
	for i, r := range rawRows {
		m := make(map[string]history.Value, len(tbl.Columns))
		for j, c := range tbl.Columns {
			m[c.Name] = r.Values[j]
		}
		baseMaps[i] = m
	}
	arrColRef, ok := sel.From.Unnest.Args[0].(*syntax.ColumnRef)
	if !ok || len(arrColRef.Parts) == 0 {
		return evalResult{}, errors.New("unnest argument is not a column reference")
	}
	arrCol := arrColRef.Parts[len(arrColRef.Parts)-1].Name
	baseCol := tbl.Columns[0].Name
	if len(sel.Items) > 0 {
		if cr, ok := sel.Items[0].Expr.(*syntax.ColumnRef); ok && len(cr.Parts) > 0 {
			baseCol = cr.Parts[len(cr.Parts)-1].Name
		}
	}
	outElemCol := "unnest"
	if sel.From.Unnest.Alias != nil {
		outElemCol = sel.From.Unnest.Alias.Name
	}
	expanded, err := UnnestRows(baseMaps, baseCol, arrCol, outElemCol)
	if err != nil {
		return evalResult{}, err
	}
	rows := make([][]history.Value, len(expanded))
	for i, m := range expanded {
		rows[i] = []history.Value{m[baseCol], m[outElemCol]}
	}
	if ordered {
		slices.SortFunc(rows, func(a, b []history.Value) int {
			return cmp.Compare(history.RowText(a), history.RowText(b))
		})
	}
	win, _, err := PageWindow(rows, pageSize, pageToken)
	if err != nil {
		return evalResult{}, err
	}
	return evalResult{mode: evalModeRows, ordered: ordered, rows: win}, nil
}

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
