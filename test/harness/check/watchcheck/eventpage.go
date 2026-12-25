package watchcheck

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"uuid"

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
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type EventRow struct {
	EventID      [16]byte
	Seq          ids.StreamSeq
	EmittedAt    ids.EpochMicros
	VisibleAt    ids.EpochMicros
	DLQAt        ids.EpochMicros
	Pos          ids.StreamPos
	Tenant       keyspace.Tenant
	DLQReason    consumerkey.DeadLetterReason
	DeliverCount uint64
	DeferCount   uint64
	RedriveCount uint64
	LastError    opt.Val[string]
}

// VisibleStreamEvents returns visible stream events for (streamID, tenant)
// reconstructed from raw-WAL stream_event keys at pt, accounting for
// visible_at promotion and max_age expiry deletions.
func (pt TimelinePoint) VisibleStreamEvents(streamID ids.ObjectID, tn keyspace.Tenant, nowMicros ids.EpochMicros) ([]EventRow, error) {
	var out []EventRow
	for _, k := range slices.Sorted(maps.Keys(pt.kvAfter)) {
		v := pt.kvAfter[k]
		kb := []byte(k)
		sid, kt, visAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(kb)
		if err != nil || sid != streamID || kt != tn || visAt > nowMicros {
			continue
		}
		bv, err := streamkey.DecodeStreamByVisibleAtValue(v)
		if err != nil {
			return nil, fmt.Errorf("decode visible stream event (stream=%d seq=%d): %w", sid, seq, err)
		}
		out = append(out, EventRow{
			EventID:   bv.EventID,
			Seq:       seq,
			EmittedAt: bv.EmittedAt,
			VisibleAt: visAt,
			Pos:       bv.Pos,
			Tenant:    kt,
		})
	}
	slices.SortFunc(out, func(a, b EventRow) int {
		if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
			return c
		}
		return bytes.Compare(a.EventID[:], b.EventID[:])
	})
	return out, nil
}

// ScheduledStreamEvents returns pending scheduled events for (streamID, tenant)
// reconstructed from raw-WAL scheduled stream_event keys at pt.
func (pt TimelinePoint) ScheduledStreamEvents(streamID ids.ObjectID, tn keyspace.Tenant) ([]EventRow, error) {
	var out []EventRow
	for _, k := range slices.Sorted(maps.Keys(pt.kvAfter)) {
		v := pt.kvAfter[k]
		kb := []byte(k)
		sid, kt, _, seq, err := streamkey.DecodeStreamSchedByTimeKey(kb)
		if err != nil || sid != streamID || kt != tn {
			continue
		}
		evID, err := streamkey.DecodeStreamEventIDValue(v)
		if err != nil {
			return nil, fmt.Errorf("decode scheduled stream event id (stream=%d seq=%d): %w", sid, seq, err)
		}
		byIDKey, err := streamkey.StreamSchedByIDKey(sid, kt, evID)
		if err != nil {
			return nil, err
		}
		byIDVal, ok := pt.kvAfter[string(byIDKey)]
		if !ok {
			return nil, fmt.Errorf("scheduled stream event %x (stream=%d seq=%d) missing by-id entry", evID, sid, seq)
		}
		sched, err := streamkey.DecodeStreamScheduled(byIDVal)
		if err != nil {
			return nil, fmt.Errorf("decode scheduled stream event %x (stream=%d seq=%d): %w", evID, sid, seq, err)
		}
		out = append(out, EventRow{
			EventID:   evID,
			Seq:       sched.Seq,
			EmittedAt: sched.EmittedAt,
			VisibleAt: sched.VisibleAt,
			Pos:       sched.Pos,
			Tenant:    kt,
		})
	}
	slices.SortFunc(out, func(a, b EventRow) int {
		if c := cmp.Compare(a.VisibleAt, b.VisibleAt); c != 0 {
			return c
		}
		return bytes.Compare(a.EventID[:], b.EventID[:])
	})
	return out, nil
}

// DeadLetterEvents returns live DLQ events for (consumerID, tenant)
// reconstructed from raw-WAL consumer_state DLQ keys at pt (reflecting DLQ
// dead_letter_max_age expiry deletions).
func (pt TimelinePoint) DeadLetterEvents(consumerID ids.ObjectID, tn keyspace.Tenant) ([]EventRow, error) {
	var out []EventRow
	for _, k := range slices.Sorted(maps.Keys(pt.kvAfter)) {
		kb := []byte(k)
		cid, kt, dlqAt, evID, err := consumerkey.DecodeConsumerDLQKey(kb)
		if err != nil || cid != consumerID || kt != tn {
			continue
		}
		dl, err := consumerkey.DecodeConsumerDeadLetter(pt.kvAfter[k])
		if err != nil {
			return nil, fmt.Errorf("decode dead-letter event %x (consumer=%d): %w", evID, cid, err)
		}
		out = append(out, EventRow{
			EventID:      evID,
			Seq:          dl.Event.Seq,
			EmittedAt:    dl.Event.EmittedAt,
			VisibleAt:    dl.Event.VisibleAt,
			DLQAt:        dlqAt,
			Pos:          dl.Event.Pos,
			Tenant:       kt,
			DLQReason:    dl.Reason,
			DeliverCount: dl.DeliverCount,
			DeferCount:   dl.DeferCount,
			RedriveCount: dl.RedriveCount,
			LastError:    dl.LastError,
		})
	}
	slices.SortFunc(out, func(a, b EventRow) int {
		if c := cmp.Compare(a.DLQAt, b.DLQAt); c != 0 {
			return c
		}
		return bytes.Compare(a.EventID[:], b.EventID[:])
	})
	return out, nil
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

// UnnestRows evaluates a 2-item FROM <base>, unnest(<arrayCol>) expansion over
// baseRows, cloning each base row map and attaching outElemCol per element.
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
			expanded := maps.Clone(row)
			if expanded == nil {
				expanded = map[string]history.Value{}
			}
			if baseCol != "" {
				expanded[baseCol] = row[baseCol]
			}
			expanded[outElemCol] = elem
			out = append(out, expanded)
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
}

var errNonPublicEval = errors.New("watchcheck: non-public namespace table evaluation is unsupported by sqlmodel")

func evalResultsEqual(a, b evalResult) bool {
	if a.mode != b.mode {
		return false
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
					var kind eventQueryKind
					if fnName == "scheduled_events" {
						kind = eventQueryScheduled
					} else {
						kind = eventQueryDeadLetters
					}
					return evalEventQuery(pt, hasPt, refPt, hasRef, nt, kt, q, sel, kind, evalNow, pageSize, pageToken)
				}
			}
		case *syntax.TableName:
			if hasPt && src.Name != nil && src.Name.Name != nil {
				objRef := objectRefFromName(src.Name)
				if objRef.Schema != catalog.PublicName {
					if nt, found := lookupNameTarget(pt, hasPt, refPt, hasRef, objRef); found && (nt.Kind == catalog.KindStream || nt.Kind == catalog.KindQueue) {
						return evalEventQuery(pt, hasPt, refPt, hasRef, nt, kt, q, sel, eventQueryVisible, evalNow, pageSize, pageToken)
					}
					return evalResult{}, errNonPublicEval
				}
				if nt, found := lookupNameTarget(pt, hasPt, refPt, hasRef, objRef); found && (nt.Kind == catalog.KindStream || nt.Kind == catalog.KindQueue) {
					return evalEventQuery(pt, hasPt, refPt, hasRef, nt, kt, q, sel, eventQueryVisible, evalNow, pageSize, pageToken)
				}
				if sel.From.Unnest != nil && len(sel.From.Unnest.Args) > 0 {
					return evalBaseUnnest(pt, hasPt, refPt, hasRef, layout, tenantRef, objRef, q, sel, params, ordered, pageSize, pageToken)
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

type eventQueryKind uint8

const (
	eventQueryVisible eventQueryKind = iota + 1
	eventQueryScheduled
	eventQueryDeadLetters
)

var eventDLQReasonNames = map[consumerkey.DeadLetterReason]string{
	consumerkey.DeadLetterMaxDeliver: "MAX_DELIVER",
	consumerkey.DeadLetterTerm:       "TERM",
	consumerkey.DeadLetterMaxDefer:   "MAX_DEFER",
}

func evalEventQuery(
	pt TimelinePoint, hasPt bool,
	refPt TimelinePoint, hasRef bool,
	nt catalog.NameTarget,
	kt keyspace.Tenant,
	q *syntax.Query,
	sel *syntax.Select,
	kind eventQueryKind,
	evalNow ids.EpochMicros,
	pageSize uint32,
	pageToken string,
) (evalResult, error) {
	if len(q.With) > 0 || len(q.Selects) != 1 || sel.Distinct || sel.Where != nil || len(sel.GroupBy) > 0 || sel.Fill != nil || sel.Having != nil || sel.From.Unnest != nil || q.OrderSwitch != nil || q.Limit != nil {
		return evalResult{}, errors.New("watchcheck: unsupported clause in event query evaluation")
	}
	if len(sel.Items) == 0 {
		return evalResult{}, errors.New("watchcheck: event query has no SELECT items")
	}
	var (
		sourceStreamID ids.ObjectID
		eventCols      []catalog.Column
		sysCols        []catalog.StreamColumn
		evs            []EventRow
		err            error
	)
	desc, hasDesc := lookupDescriptor(pt, hasPt, refPt, hasRef, nt.ID)
	if !hasDesc {
		return evalResult{}, fmt.Errorf("watchcheck: descriptor for event object %d not found", nt.ID)
	}
	switch kind {
	case eventQueryVisible, eventQueryScheduled:
		sysCols = catalog.EventSystemColumns()
		if kind == eventQueryScheduled {
			sysCols = catalog.ScheduledSystemColumns()
		}
		switch d := desc.(type) {
		case *catalog.Stream:
			sourceStreamID = d.ID
			eventCols = d.Schema.Columns
		case *catalog.Queue:
			sourceStreamID = d.ID
			eventCols = d.Schema.Columns
		default:
			return evalResult{}, fmt.Errorf("watchcheck: unsupported stream descriptor %T for object %d", desc, nt.ID)
		}
		if kind == eventQueryVisible {
			evs, err = pt.VisibleStreamEvents(nt.ID, kt, evalNow)
		} else {
			evs, err = pt.ScheduledStreamEvents(nt.ID, kt)
		}
	case eventQueryDeadLetters:
		sysCols = catalog.DeadLetterSystemColumns()
		switch d := desc.(type) {
		case *catalog.Consumer:
			sourceStreamID = d.Stream
			sd, ok := lookupDescriptor(pt, hasPt, refPt, hasRef, d.Stream)
			if !ok {
				return evalResult{}, fmt.Errorf("watchcheck: source stream descriptor %d for consumer %d not found", d.Stream, nt.ID)
			}
			stDesc, ok := sd.(*catalog.Stream)
			if !ok {
				return evalResult{}, fmt.Errorf("watchcheck: source descriptor %d for consumer %d is %T, want *catalog.Stream", d.Stream, nt.ID, sd)
			}
			eventCols = stDesc.Schema.Columns
		case *catalog.Queue:
			sourceStreamID = d.ID
			eventCols = d.Schema.Columns
		default:
			return evalResult{}, fmt.Errorf("watchcheck: unsupported dead_letters descriptor %T for object %d", desc, nt.ID)
		}
		evs, err = pt.DeadLetterEvents(nt.ID, kt)
	}
	if err != nil {
		return evalResult{}, err
	}
	validCols := make(map[string]bool, len(sysCols)+len(eventCols))
	for _, sc := range sysCols {
		validCols[sc.Name] = true
	}
	for _, ec := range eventCols {
		validCols[ec.Name] = true
	}
	selectCols := make([]string, len(sel.Items))
	for i, it := range sel.Items {
		if it.Star {
			return evalResult{}, errors.New("watchcheck: SELECT * is unsupported in event query evaluation")
		}
		cr, ok := it.Expr.(*syntax.ColumnRef)
		if !ok || len(cr.Parts) == 0 {
			return evalResult{}, fmt.Errorf("watchcheck: SELECT item %d in event query is not a column reference", i)
		}
		name := cr.Parts[len(cr.Parts)-1].Name
		if !validCols[name] {
			return evalResult{}, fmt.Errorf("watchcheck: unknown column %q in event query", name)
		}
		if name == "_receipt" {
			return evalResult{}, errors.New("watchcheck: _receipt projection is unsupported in event query evaluation")
		}
		selectCols[i] = name
	}
	orderSpecs, err := parseColumnOrderSpecs(q.OrderBy, validCols)
	if err != nil {
		return evalResult{}, fmt.Errorf("watchcheck: event query ORDER BY: %w", err)
	}
	for _, o := range orderSpecs {
		if o.col == "_receipt" {
			return evalResult{}, errors.New("watchcheck: _receipt ordering is unsupported in event query evaluation")
		}
	}

	rowMaps := make([]map[string]history.Value, 0, len(evs))
	for _, ev := range evs {
		raw, ok := pt.streamEvents[streamEventPos{stream: sourceStreamID, pos: ev.Pos}]
		if !ok {
			return evalResult{}, fmt.Errorf("watchcheck: raw stream event bytes missing for stream %d pos %d (event %x)", sourceStreamID, ev.Pos, ev.EventID)
		}
		se, derr := logentry.DecodeStreamEvent(raw)
		if derr != nil {
			return evalResult{}, fmt.Errorf("watchcheck: decode raw stream event for stream %d pos %d: %w", sourceStreamID, ev.Pos, derr)
		}
		se.Seq, se.EmittedAt, se.VisibleAt = ev.Seq, ev.EmittedAt, ev.VisibleAt
		m, merr := eventRowMap(se, ev, kind, eventCols)
		if merr != nil {
			return evalResult{}, merr
		}
		rowMaps = append(rowMaps, m)
	}
	if len(orderSpecs) > 0 {
		if err := sortRowMaps(rowMaps, orderSpecs); err != nil {
			return evalResult{}, err
		}
	}
	rows := make([][]history.Value, len(rowMaps))
	for i, m := range rowMaps {
		row := make([]history.Value, len(selectCols))
		for j, col := range selectCols {
			row[j] = m[col]
		}
		rows[i] = row
	}
	win, _, err := PageWindow(rows, pageSize, pageToken)
	if err != nil {
		return evalResult{}, err
	}
	return evalResult{mode: evalModeEvents, ordered: len(orderSpecs) > 0, rows: win}, nil
}

func eventRowMap(se logentry.StreamEvent, ev EventRow, kind eventQueryKind, eventCols []catalog.Column) (map[string]history.Value, error) {
	m := make(map[string]history.Value, len(catalog.DeadLetterSystemColumns())+len(eventCols))
	m["_event_id"] = history.UUIDValue(uuid.UUID(se.EventID).String())
	m["_seq"] = history.Uint64Value(uint64(se.Seq))
	emitted, ok := timeval.TimestampFromMicros(int64(se.EmittedAt))
	if !ok {
		return nil, fmt.Errorf("watchcheck: event %d emitted_at %d out of range", se.Seq, se.EmittedAt)
	}
	m["_emitted_at"] = history.TimestampValue(emitted.Micros()/1e6, int32((emitted.Micros()%1e6)*1000))
	visible, ok := timeval.TimestampFromMicros(int64(se.VisibleAt))
	if !ok {
		return nil, fmt.Errorf("watchcheck: event %d visible_at %d out of range", se.Seq, se.VisibleAt)
	}
	m["_visible_at"] = history.TimestampValue(visible.Micros()/1e6, int32((visible.Micros()%1e6)*1000))
	if se.HasOrderingKey {
		m["_ordering_key"] = history.StringValue(se.OrderingKey.Raw())
	} else {
		m["_ordering_key"] = history.NullValue()
	}
	if se.HasName {
		m["_name"] = history.StringValue(se.Name.Raw())
	} else {
		m["_name"] = history.NullValue()
	}
	hdrs := make([]history.MapEntry, len(se.Headers))
	for i, h := range se.Headers {
		hdrs[i] = history.MapEntry{Key: history.StringValue(h.Name), Value: history.StringValue(h.Value.Raw())}
	}
	m["_headers"] = history.MapValue(hdrs...)
	causedBy := make([]history.Value, len(se.CausedBy))
	for i, cid := range se.CausedBy {
		causedBy[i] = history.UUIDValue(uuid.UUID(cid).String())
	}
	m["_caused_by"] = history.ArrayValue(causedBy...)
	if kind == eventQueryDeadLetters {
		dlqAt, ok := timeval.TimestampFromMicros(int64(ev.DLQAt))
		if !ok {
			return nil, fmt.Errorf("watchcheck: dead-letter event %d dead_lettered_at %d out of range", se.Seq, ev.DLQAt)
		}
		m["_dead_lettered_at"] = history.TimestampValue(dlqAt.Micros()/1e6, int32((dlqAt.Micros()%1e6)*1000))
		reason, ok := eventDLQReasonNames[ev.DLQReason]
		if !ok {
			return nil, fmt.Errorf("watchcheck: dead-letter event %d unknown reason %d", se.Seq, ev.DLQReason)
		}
		m["_dead_letter_reason"] = history.StringValue(reason)
		m["_deliver_count"] = history.Uint64Value(ev.DeliverCount)
		m["_defer_count"] = history.Uint64Value(ev.DeferCount)
		m["_redrive_count"] = history.Uint64Value(ev.RedriveCount)
		if le, has := ev.LastError.Get(); has {
			m["_last_error"] = history.StringValue(le)
		} else {
			m["_last_error"] = history.NullValue()
		}
	}
	if len(eventCols) > 0 {
		typed := make([]types.Value, len(eventCols))
		if err := codec.DecodeEventColumnsInto(eventCols, nil, se.Payload.Bytes(), typed); err != nil {
			return nil, fmt.Errorf("watchcheck: decode event %d payload: %w", se.Seq, err)
		}
		for i, c := range eventCols {
			hv, err := sqlmodel.ValueOf(typed[i], c.Type)
			if err != nil {
				return nil, fmt.Errorf("watchcheck: convert event %d column %q: %w", se.Seq, c.Name, err)
			}
			m[c.Name] = hv
		}
	}
	return m, nil
}

type colOrderSpec struct {
	col        string
	desc       bool
	nullsFirst bool
}

func parseColumnOrderSpecs(items []*syntax.OrderItem, validCols map[string]bool) ([]colOrderSpec, error) {
	if len(items) == 0 {
		return nil, nil
	}
	specs := make([]colOrderSpec, len(items))
	for i, it := range items {
		cr, ok := it.Expr.(*syntax.ColumnRef)
		if !ok || len(cr.Parts) == 0 {
			return nil, fmt.Errorf("ORDER BY item %d is not a column reference", i)
		}
		col := cr.Parts[len(cr.Parts)-1].Name
		if validCols != nil && !validCols[col] {
			return nil, fmt.Errorf("unknown ORDER BY column %q", col)
		}
		nf := it.Desc
		switch it.Nulls {
		case syntax.NullsFirst:
			nf = true
		case syntax.NullsLast:
			nf = false
		}
		specs[i] = colOrderSpec{col: col, desc: it.Desc, nullsFirst: nf}
	}
	return specs, nil
}

func sortRowMaps(rows []map[string]history.Value, specs []colOrderSpec) error {
	var sortErr error
	slices.SortFunc(rows, func(a, b map[string]history.Value) int {
		if sortErr != nil {
			return 0
		}
		for _, sp := range specs {
			av := a[sp.col]
			bv := b[sp.col]
			if av.Null || bv.Null {
				if av.Null && bv.Null {
					continue
				}
				if av.Null == sp.nullsFirst {
					return -1
				}
				return 1
			}
			c, err := sqlmodel.CompareValues(av, bv)
			if err != nil {
				sortErr = fmt.Errorf("watchcheck: compare ORDER BY column %q: %w", sp.col, err)
				return 0
			}
			if sp.desc {
				c = -c
			}
			if c != 0 {
				return c
			}
		}
		return 0
	})
	return sortErr
}

func evalBaseUnnest(
	pt TimelinePoint, hasPt bool,
	refPt TimelinePoint, hasRef bool,
	layout sqlmodel.TenantLayout,
	tenantRef string,
	baseRef ObjectRef,
	q *syntax.Query,
	sel *syntax.Select,
	params []history.Value,
	ordered bool,
	pageSize uint32,
	pageToken string,
) (evalResult, error) {
	if len(q.With) > 0 || len(q.Selects) != 1 || sel.Distinct || len(sel.GroupBy) > 0 || sel.Fill != nil || sel.Having != nil || q.OrderSwitch != nil || q.Limit != nil {
		return evalResult{}, errors.New("watchcheck: unsupported clause in base unnest evaluation")
	}
	if sel.From.Unnest.Name == nil || !strings.EqualFold(sel.From.Unnest.Name.Name, "unnest") || len(sel.From.Unnest.Args) != 1 {
		return evalResult{}, errors.New("watchcheck: unsupported table function in base unnest evaluation")
	}
	if len(sel.Items) == 0 {
		return evalResult{}, errors.New("watchcheck: base unnest query has no SELECT items")
	}
	cat, st, err := buildEvalState(pt, hasPt, refPt, hasRef, layout)
	if err != nil {
		return evalResult{}, err
	}
	tbl, ok := cat.Table(baseRef.Name)
	if !ok {
		return evalResult{}, fmt.Errorf("base table %s not found for unnest evaluation", baseRef.Name)
	}
	validCols := make(map[string]bool, len(tbl.Columns)+1)
	for _, c := range tbl.Columns {
		validCols[c.Name] = true
	}
	arrColRef, ok := sel.From.Unnest.Args[0].(*syntax.ColumnRef)
	if !ok || len(arrColRef.Parts) == 0 {
		return evalResult{}, errors.New("unnest argument is not a column reference")
	}
	arrCol := arrColRef.Parts[len(arrColRef.Parts)-1].Name
	if !validCols[arrCol] {
		return evalResult{}, fmt.Errorf("watchcheck: unknown unnest column %q in table %s", arrCol, baseRef.Name)
	}
	outElemCol := "unnest"
	if sel.From.Unnest.Alias != nil {
		outElemCol = sel.From.Unnest.Alias.Name
	}
	validCols[outElemCol] = true

	selectCols := make([]string, len(sel.Items))
	for i, it := range sel.Items {
		if it.Star {
			return evalResult{}, errors.New("watchcheck: SELECT * is unsupported in base unnest evaluation")
		}
		cr, ok := it.Expr.(*syntax.ColumnRef)
		if !ok || len(cr.Parts) == 0 {
			return evalResult{}, fmt.Errorf("watchcheck: SELECT item %d in base unnest query is not a column reference", i)
		}
		col := cr.Parts[len(cr.Parts)-1].Name
		if !validCols[col] {
			return evalResult{}, fmt.Errorf("watchcheck: unknown SELECT column %q in base unnest query", col)
		}
		selectCols[i] = col
	}
	orderSpecs, err := parseColumnOrderSpecs(q.OrderBy, validCols)
	if err != nil {
		return evalResult{}, fmt.Errorf("watchcheck: base unnest ORDER BY: %w", err)
	}

	rawRows, err := st.Rows(tbl.ID, tenantRef)
	if err != nil {
		return evalResult{}, err
	}
	baseMaps := make([]map[string]history.Value, len(rawRows))
	for i, r := range rawRows {
		baseMap := make(map[string]history.Value, len(tbl.Columns))
		for j, c := range tbl.Columns {
			baseMap[c.Name] = r.Values[j]
		}
		baseMaps[i] = baseMap
	}
	allExpanded, err := UnnestRows(baseMaps, tbl.Columns[0].Name, arrCol, outElemCol)
	if err != nil {
		return evalResult{}, err
	}
	var expanded []map[string]history.Value
	for _, row := range allExpanded {
		if sel.Where != nil {
			match, werr := evalSimpleWhere(sel.Where, row, validCols, params)
			if werr != nil {
				return evalResult{}, werr
			}
			if !match {
				continue
			}
		}
		expanded = append(expanded, row)
	}
	if len(orderSpecs) > 0 {
		if err := sortRowMaps(expanded, orderSpecs); err != nil {
			return evalResult{}, err
		}
	}
	rows := make([][]history.Value, len(expanded))
	for i, m := range expanded {
		row := make([]history.Value, len(selectCols))
		for j, col := range selectCols {
			row[j] = m[col]
		}
		rows[i] = row
	}
	win, _, err := PageWindow(rows, pageSize, pageToken)
	if err != nil {
		return evalResult{}, err
	}
	return evalResult{mode: evalModeRows, ordered: ordered, rows: win}, nil
}

func evalSimpleWhere(expr syntax.Expr, row map[string]history.Value, validCols map[string]bool, params []history.Value) (bool, error) {
	switch e := expr.(type) {
	case *syntax.Chain:
		switch e.Op {
		case syntax.OpAnd:
			for _, t := range e.Terms {
				ok, err := evalSimpleWhere(t, row, validCols, params)
				if err != nil {
					return false, err
				}
				if !ok {
					return false, nil
				}
			}
			return true, nil
		case syntax.OpOr:
			for _, t := range e.Terms {
				ok, err := evalSimpleWhere(t, row, validCols, params)
				if err != nil {
					return false, err
				}
				if ok {
					return true, nil
				}
			}
			return false, nil
		case syntax.OpConcat:
			return false, fmt.Errorf("watchcheck: unsupported WHERE chain operator %d", e.Op)
		default:
			return false, fmt.Errorf("watchcheck: unsupported WHERE chain operator %d", e.Op)
		}
	case *syntax.Unary:
		if e.Op != syntax.OpNot {
			return false, fmt.Errorf("watchcheck: unsupported WHERE unary operator %d", e.Op)
		}
		ok, err := evalSimpleWhere(e.X, row, validCols, params)
		if err != nil {
			return false, err
		}
		return !ok, nil
	case *syntax.IsNull:
		val, err := evalSimpleOperand(e.X, row, validCols, params)
		if err != nil {
			return false, err
		}
		if e.Not {
			return !val.Null, nil
		}
		return val.Null, nil
	case *syntax.Binary:
		lv, err := evalSimpleOperand(e.L, row, validCols, params)
		if err != nil {
			return false, err
		}
		rv, err := evalSimpleOperand(e.R, row, validCols, params)
		if err != nil {
			return false, err
		}
		if lv.Null || rv.Null {
			return false, nil
		}
		c, err := sqlmodel.CompareValues(lv, rv)
		if err != nil {
			return false, fmt.Errorf("watchcheck: WHERE comparison: %w", err)
		}
		switch e.Op {
		case syntax.OpEq:
			return c == 0, nil
		case syntax.OpNe:
			return c != 0, nil
		case syntax.OpLt:
			return c < 0, nil
		case syntax.OpLe:
			return c <= 0, nil
		case syntax.OpGt:
			return c > 0, nil
		case syntax.OpGe:
			return c >= 0, nil
		case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
			syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText,
			syntax.OpIndex, syntax.OpField, syntax.OpProject:
			return false, fmt.Errorf("watchcheck: unsupported WHERE binary operator %d", e.Op)
		default:
			return false, fmt.Errorf("watchcheck: unsupported WHERE binary operator %d", e.Op)
		}
	default:
		return false, fmt.Errorf("watchcheck: unsupported WHERE expression %T in base unnest evaluation", expr)
	}
}

func evalSimpleOperand(expr syntax.Expr, row map[string]history.Value, validCols map[string]bool, params []history.Value) (history.Value, error) {
	switch e := expr.(type) {
	case *syntax.ColumnRef:
		if len(e.Parts) == 0 {
			return history.Value{}, errors.New("watchcheck: empty column reference in WHERE")
		}
		col := e.Parts[len(e.Parts)-1].Name
		if !validCols[col] {
			return history.Value{}, fmt.Errorf("watchcheck: unknown WHERE column %q", col)
		}
		return row[col], nil
	case *syntax.Param:
		idx := e.Index
		if e.Name != "" && strings.HasPrefix(e.Name, "p") {
			if n, err := strconv.Atoi(strings.TrimPrefix(e.Name, "p")); err == nil && n >= 1 {
				idx = n - 1
			}
		}
		if idx < 0 || idx >= len(params) {
			return history.Value{}, fmt.Errorf("watchcheck: missing parameter $%s in WHERE", e.Name)
		}
		return params[idx], nil
	case *syntax.Literal:
		raw := e.Text.Raw()
		switch e.Kind {
		case syntax.LiteralInt:
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return history.Value{}, fmt.Errorf("watchcheck: invalid integer literal in WHERE: %w", err)
			}
			return history.Int64Value(n), nil
		case syntax.LiteralFloat, syntax.LiteralDecimal:
			f, err := strconv.ParseFloat(raw, 64)
			if err != nil {
				return history.Value{}, fmt.Errorf("watchcheck: invalid numeric literal in WHERE: %w", err)
			}
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return history.Value{}, errors.New("watchcheck: non-finite numeric literal in WHERE")
			}
			return history.Float64Value(f), nil
		case syntax.LiteralString:
			return history.StringValue(raw), nil
		case syntax.LiteralBool:
			return history.BoolValue(strings.EqualFold(raw, "TRUE")), nil
		case syntax.LiteralNull:
			return history.NullValue(), nil
		case syntax.LiteralBytes:
			return history.Value{}, fmt.Errorf("watchcheck: unsupported literal kind %d in WHERE", e.Kind)
		default:
			return history.Value{}, fmt.Errorf("watchcheck: unsupported literal kind %d in WHERE", e.Kind)
		}
	default:
		return history.Value{}, fmt.Errorf("watchcheck: unsupported WHERE operand %T in base unnest evaluation", expr)
	}
}
