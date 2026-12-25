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
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// TimelinePoint captures one raw committed WAL entry on a shard BEFORE
// BuildEpochCommits filters catalog-sync entries.
type TimelinePoint struct {
	ShardID           ids.ShardID
	LSN               logentry.LSN
	CatalogVersion    ids.CatalogVersion
	ShardMapEpoch     ids.ShardMapEpoch
	RefLSN            logentry.LSN
	LeaderTime        time.Time
	CatalogChanged    bool
	NonResultOnly     bool
	HasStreamMutation bool
	HasDLQMutation    bool
	CleanupRanges     []logentry.TableDeleteRange
	Mutations         []logentry.Mutation
	TouchedObjects    map[ids.ObjectID]bool
	TouchedNames      map[string]bool
	TouchedKeys       map[string]bool
	kvAfter           map[string][]byte
	namesAfter        map[string]ids.ObjectID
	descsAfter        map[ids.ObjectID]catalog.Descriptor
}

// RawTimeline holds per-shard raw committed entries ordered by LSN together
// with the reconstructed RefKV projection timeline from the Global Shard.
type RawTimeline struct {
	ByShard map[ids.ShardID][]TimelinePoint
	Ref     []TimelinePoint
}

// BuildRawTimeline decodes raw per-shard committed FrameEntry values directly
// before BuildEpochCommits filters catalog-sync entries, reconstructing exact
// local shard and RefKV visibility points.
func BuildRawTimeline(frames []commitlog.FrameEntry, initialEpoch ids.ShardMapEpoch) (*RawTimeline, error) {
	grouped := make(map[ids.ShardID][]commitlog.FrameEntry)
	for _, fe := range frames {
		grouped[fe.ShardID] = append(grouped[fe.ShardID], fe)
	}
	tl := &RawTimeline{
		ByShard: make(map[ids.ShardID][]TimelinePoint, len(grouped)),
	}
	epoch := initialEpoch
	for _, sid := range slices.Sorted(maps.Keys(grouped)) {
		sframes := slices.Clone(grouped[sid])
		slices.SortFunc(sframes, func(a, b commitlog.FrameEntry) int {
			return cmp.Compare(a.LSN, b.LSN)
		})
		kv := map[string][]byte{}
		names := map[string]ids.ObjectID{}
		descs := map[ids.ObjectID]catalog.Descriptor{}
		var prevCatVer ids.CatalogVersion
		pts := make([]TimelinePoint, 0, len(sframes))
		for _, fe := range sframes {
			entry, err := logentry.DecodeEntry(fe.LSN, fe.Data)
			if err != nil {
				return nil, fmt.Errorf("decode raw frame on shard %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
			}
			catVer := ids.CatalogVersion(entry.CatalogVersion)
			if fe.ShardID == shardmap.MetaID && slices.ContainsFunc(entry.Mutations, logentry.ChangesCatalog) {
				catVer = ids.CatalogVersion(fe.LSN)
			} else if catVer < prevCatVer {
				catVer = prevCatVer
			}
			prevCatVer = catVer

			pt := TimelinePoint{
				ShardID:        fe.ShardID,
				LSN:            fe.LSN,
				CatalogVersion: catVer,
				ShardMapEpoch:  epoch,
				LeaderTime:     entry.LeaderTime,
				NonResultOnly:  len(entry.Mutations) > 0,
				Mutations:      entry.Mutations,
				TouchedObjects: map[ids.ObjectID]bool{},
				TouchedNames:   map[string]bool{},
				TouchedKeys:    map[string]bool{},
			}
			if fe.ShardID == shardmap.GlobalID {
				pt.RefLSN = fe.LSN
			}
			for _, m := range entry.Mutations {
				switch mut := m.(type) {
				case logentry.TablePut:
					if isNonResultKind(mut.Key) {
						continue
					}
					pt.NonResultOnly = false
					pt.TouchedKeys[string(mut.Key)] = true
					kv[string(mut.Key)] = bytes.Clone(mut.Value)
					recordCatalogMutation(&pt, mut.Key, mut.Value, false, names, descs)
					recordDataMutation(&pt, mut.Key)
					if sm, ok := tryDecodeShardMap(mut.Key, mut.Value); ok {
						epoch = sm.Epoch
						pt.ShardMapEpoch = epoch
					}
				case logentry.TableDelete:
					if isNonResultKind(mut.Key) {
						continue
					}
					pt.NonResultOnly = false
					pt.TouchedKeys[string(mut.Key)] = true
					delete(kv, string(mut.Key))
					recordCatalogMutation(&pt, mut.Key, nil, true, names, descs)
					recordDataMutation(&pt, mut.Key)
				case logentry.TableDeleteRange:
					if isNonResultRange(mut.Lower, mut.Upper) {
						continue
					}
					pt.NonResultOnly = false
					pt.CleanupRanges = append(pt.CleanupRanges, mut)
					applyDeleteRange(kv, mut.Lower, mut.Upper, &pt, names, descs)
					if overlapsKeyKind(mut.Lower, mut.Upper, keys.Descriptor) || overlapsKeyKind(mut.Lower, mut.Upper, keys.Name) {
						pt.CatalogChanged = true
					}
					if overlapsKeyKind(mut.Lower, mut.Upper, keys.StreamEvent) {
						pt.HasStreamMutation = true
					}
					if overlapsKeyKind(mut.Lower, mut.Upper, keys.ConsumerState) {
						pt.HasDLQMutation = true
					}
				case logentry.StreamAppend, logentry.StreamDelete:
					pt.NonResultOnly = false
					pt.HasStreamMutation = true
				}
			}
			pt.kvAfter = cloneKV(kv)
			pt.namesAfter = maps.Clone(names)
			pt.descsAfter = maps.Clone(descs)
			pts = append(pts, pt)
		}
		tl.ByShard[sid] = pts
		if sid == shardmap.GlobalID {
			tl.Ref = pts
		}
	}
	return tl, nil
}

// PointAt returns the latest TimelinePoint on shardID with LSN <= lsn.
func (tl *RawTimeline) PointAt(shardID ids.ShardID, lsn logentry.LSN) (TimelinePoint, bool) {
	pts := tl.ByShard[shardID]
	var out TimelinePoint
	found := false
	for _, pt := range pts {
		if pt.LSN > lsn {
			break
		}
		out = pt
		found = true
	}
	return out, found
}

// RefPointAt returns the latest Global Shard TimelinePoint with LSN <= refLSN.
func (tl *RawTimeline) RefPointAt(refLSN logentry.LSN) (TimelinePoint, bool) {
	var out TimelinePoint
	found := false
	for _, pt := range tl.Ref {
		if pt.LSN > refLSN {
			break
		}
		out = pt
		found = true
	}
	return out, found
}

// PointsBetween returns all TimelinePoints on shardID with from < LSN <= to.
func (tl *RawTimeline) PointsBetween(shardID ids.ShardID, from, to logentry.LSN) []TimelinePoint {
	var out []TimelinePoint
	for _, pt := range tl.ByShard[shardID] {
		if pt.LSN <= from {
			continue
		}
		if pt.LSN > to {
			break
		}
		out = append(out, pt)
	}
	return out
}

// RefPointsBetween returns all Global Shard TimelinePoints with from < LSN <= to.
func (tl *RawTimeline) RefPointsBetween(from, to logentry.LSN) []TimelinePoint {
	var out []TimelinePoint
	for _, pt := range tl.Ref {
		if pt.LSN <= from {
			continue
		}
		if pt.LSN > to {
			break
		}
		out = append(out, pt)
	}
	return out
}

// keyKindClass classifies every key kind in defs/keys exhaustively via
// keys.NewTable so adding a new key kind fails to compile until classified.
type keyKindClass uint8

const (
	keyKindData keyKindClass = iota
	keyKindNonResult
	keyKindDescriptor
	keyKindName
	keyKindStream
	keyKindConsumer
)

var keyClasses = keys.NewTable(keys.Cases[keyKindClass]{
	TableRow:          keyKindData,
	IndexEntry:        keyKindData,
	UniqueEntry:       keyKindData,
	AutoIncrement:     keyKindData,
	IdempotencyKey:    keyKindData,
	Job:               keyKindData,
	StatementStats:    keyKindNonResult,
	Descriptor:        keyKindDescriptor,
	Name:              keyKindName,
	IdCounter:         keyKindData,
	ConsumerState:     keyKindConsumer,
	Role:              keyKindData,
	Grant:             keyKindData,
	Token:             keyKindData,
	Issuer:            keyKindData,
	TokenHash:         keyKindData,
	ClusterState:      keyKindData,
	StreamEnd:         keyKindData,
	ColumnarPart:      keyKindData,
	ColumnarWatermark: keyKindData,
	ShardMap:          keyKindData,
	RowIdCounter:      keyKindData,
	RowIdMap:          keyKindData,
	ColumnarMark:      keyKindData,
	StreamEvent:       keyKindStream,
	StreamMeta:        keyKindData,
	ScheduleState:     keyKindData,
	TenantFence:       keyKindData,
	OutboxMeta:        keyKindData,
	OutboxPayload:     keyKindData,
	InboxDedup:        keyKindData,
	RetiredDedup:      keyKindData,
	ControlState:      keyKindData,
	DatabaseId:        keyKindData,
	TenantStats:       keyKindNonResult,
	CompletedEvent:    keyKindNonResult,
	JobProgress:       keyKindNonResult,
})

var rowObjectIDKinds = keys.NewTable(keys.Cases[uint8]{
	TableRow:          1,
	IndexEntry:        2,
	UniqueEntry:       2,
	AutoIncrement:     0,
	IdempotencyKey:    0,
	Job:               0,
	StatementStats:    0,
	Descriptor:        0,
	Name:              0,
	IdCounter:         0,
	ConsumerState:     0,
	Role:              0,
	Grant:             0,
	Token:             0,
	Issuer:            0,
	TokenHash:         0,
	ClusterState:      0,
	StreamEnd:         0,
	ColumnarPart:      0,
	ColumnarWatermark: 0,
	ShardMap:          0,
	RowIdCounter:      0,
	RowIdMap:          2,
	ColumnarMark:      0,
	StreamEvent:       0,
	StreamMeta:        0,
	ScheduleState:     0,
	TenantFence:       0,
	OutboxMeta:        0,
	OutboxPayload:     0,
	InboxDedup:        0,
	RetiredDedup:      0,
	ControlState:      0,
	DatabaseId:        0,
	TenantStats:       0,
	CompletedEvent:    0,
	JobProgress:       0,
})

func isNonResultKind(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && keyClasses.Get(k) == keyKindNonResult
}

func isNonResultRange(lower, upper []byte) bool {
	sawAny := false
	for _, k := range keys.Kinds() {
		if !overlapsKeyKind(lower, upper, k) {
			continue
		}
		sawAny = true
		if keyClasses.Get(k) != keyKindNonResult {
			return false
		}
	}
	return sawAny
}

func overlapsKeyKind(lower, upper []byte, k keys.Kind) bool {
	return bytes.Compare(lower, k.End()) < 0 && (upper == nil || bytes.Compare(k.Tag(), upper) < 0)
}

func recordCatalogMutation(pt *TimelinePoint, key, val []byte, deleted bool, names map[string]ids.ObjectID, descs map[ids.ObjectID]catalog.Descriptor) {
	k, ok := keys.KindOf(key)
	if !ok {
		return
	}
	cls := keyClasses.Get(k)
	if cls == keyKindDescriptor {
		pt.CatalogChanged = true
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return
		}
		pt.TouchedObjects[id] = true
		if deleted {
			delete(descs, id)
			return
		}
		if d, err := catalog.DecodeDescriptor(id, val); err == nil {
			descs[id] = d
		}
		return
	}
	if cls == keyKindName {
		pt.CatalogChanged = true
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return
		}
		full := name
		if ns != catalog.PublicID && ns != catalog.NoNamespace {
			full = fmt.Sprintf("ns%d.%s", ns, name)
		}
		pt.TouchedNames[name] = true
		pt.TouchedNames[full] = true
		if oldID, had := names[full]; had {
			pt.TouchedObjects[oldID] = true
		}
		if deleted {
			delete(names, full)
			return
		}
		if nt, err := catalog.DecodeNameTarget(val); err == nil {
			names[full] = nt.ID
			pt.TouchedObjects[nt.ID] = true
		}
	}
}

func recordDataMutation(pt *TimelinePoint, key []byte) {
	k, ok := keys.KindOf(key)
	if !ok {
		return
	}
	if cls := keyClasses.Get(k); cls == keyKindStream {
		if !streamkey.IsTenantStatsKey(key) {
			pt.HasStreamMutation = true
			if sid, _, _, err := streamkey.DecodeStreamEventPrefix(key); err == nil {
				pt.TouchedObjects[sid] = true
			}
		}
		return
	} else if cls == keyKindConsumer {
		if consumerkey.IsDeadLetterIndexKey(key) {
			pt.HasDLQMutation = true
			if cid, _, _, err := consumerkey.DecodeConsumerStatePrefix(key); err == nil {
				pt.TouchedObjects[cid] = true
			}
		}
		return
	}
	switch rowObjectIDKinds.Get(k) {
	case 1:
		if oid, _, _, err := tablekey.DecodeTableRowPrefix(key, 0); err == nil {
			pt.TouchedObjects[oid] = true
		}
	case 2:
		if oid, ok := decodeKeyencObjectID(key, k.Tag()); ok {
			pt.TouchedObjects[oid] = true
		}
	}
}

func decodeKeyencObjectID(key, tag []byte) (ids.ObjectID, bool) {
	if !bytes.HasPrefix(key, tag) || len(key) <= len(tag) {
		return 0, false
	}
	src := key[len(tag):]
	const maxOneByte = 0xf7
	first := src[0]
	if first <= maxOneByte {
		return ids.ObjectID(first), first != 0
	}
	n := int(first - maxOneByte)
	if len(src)-1 < n || n > 8 {
		return 0, false
	}
	var id uint64
	for _, b := range src[1 : 1+n] {
		id = (id << 8) | uint64(b)
	}
	return ids.ObjectID(id), id != 0
}

func applyDeleteRange(kv map[string][]byte, lower, upper []byte, pt *TimelinePoint, names map[string]ids.ObjectID, descs map[ids.ObjectID]catalog.Descriptor) {
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		kb := []byte(k)
		if bytes.Compare(kb, lower) < 0 {
			continue
		}
		if upper != nil && bytes.Compare(kb, upper) >= 0 {
			continue
		}
		pt.TouchedKeys[k] = true
		recordCatalogMutation(pt, kb, nil, true, names, descs)
		recordDataMutation(pt, kb)
		delete(kv, k)
	}
}

func tryDecodeShardMap(key, val []byte) (shardmap.Map, bool) {
	if !bytes.Equal(key, keyspace.ShardMapKey()) {
		return shardmap.Map{}, false
	}
	sm, err := shardmap.Unmarshal(val)
	return sm, err == nil
}

func cloneKV(in map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(in))
	for _, k := range slices.Sorted(maps.Keys(in)) {
		out[k] = bytes.Clone(in[k])
	}
	return out
}

// EventRow represents one reconstructed stream or DLQ event visible at a
// TimelinePoint.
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

// EvalModelQuery evaluates a table, link, SHARED, subquery, ORDER BY SWITCH, or
// scheduled_events() SELECT query via sqlmodel and explicitly fails on
// sqlmodel.NotRunForm so unmodeled forms are never credited as semantic passes.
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

// QueryTargetRefs extracts table/stream/queue/consumer names referenced in a
// SELECT statement so WT-2 can match raw-WAL mutations against watched objects.
func QueryTargetRefs(sqlText string) ([]string, error) {
	parsed, perr := syntax.Parse(sqlText)
	if perr != nil {
		return nil, perr
	}
	q, ok := parsed.Statement.(*syntax.Query)
	if !ok {
		return nil, errors.New("watch query is not a SELECT statement")
	}
	seen := map[string]bool{}
	var walk func(*syntax.Query)
	walk = func(cur *syntax.Query) {
		for _, cte := range cur.With {
			walk(cte.Query)
		}
		for _, sel := range cur.Selects {
			if sel.From != nil {
				collectFromRef(sel.From.First, seen)
			}
			if sel.Where != nil {
				_ = checkcore.ExprQueries(sel.Where, func(sub *syntax.Query) error {
					walk(sub)
					return nil
				})
			}
			for _, it := range sel.Items {
				if it.Expr != nil {
					_ = checkcore.ExprQueries(it.Expr, func(sub *syntax.Query) error {
						walk(sub)
						return nil
					})
				}
			}
			if sel.Having != nil {
				_ = checkcore.ExprQueries(sel.Having, func(sub *syntax.Query) error {
					walk(sub)
					return nil
				})
			}
		}
	}
	walk(q)
	return slices.Sorted(maps.Keys(seen)), nil
}

func collectFromRef(src syntax.TableRef, seen map[string]bool) {
	switch s := src.(type) {
	case *syntax.TableName:
		if s.Name != nil && s.Name.Name != nil {
			seen[s.Name.Name.Name] = true
		}
	case *syntax.TableFunc:
		if s.Name == nil {
			return
		}
		if (s.Name.Name == "scheduled_events" || s.Name.Name == "dead_letters") && len(s.Args) > 0 {
			if col, ok := s.Args[0].(*syntax.ColumnRef); ok && len(col.Parts) > 0 {
				seen[col.Parts[len(col.Parts)-1].Name] = true
			}
		}
	}
}

// TouchMatchesRefs reports whether pt mutated any object name, descriptor, or
// row belonging to refs (matching by current name map or TouchedNames).
func (pt TimelinePoint) TouchMatchesRefs(refs []string, knownNameIDs map[string][]ids.ObjectID) bool {
	if pt.NonResultOnly {
		return false
	}
	for _, ref := range refs {
		short := ref
		if _, after, ok := strings.Cut(ref, "."); ok {
			short = after
		}
		if pt.TouchedNames[ref] || pt.TouchedNames[short] {
			return true
		}
		for _, id := range knownNameIDs[ref] {
			if pt.TouchedObjects[id] {
				return true
			}
		}
		for _, id := range knownNameIDs[short] {
			if pt.TouchedObjects[id] {
				return true
			}
		}
		if id, ok := pt.namesAfter[ref]; ok && pt.TouchedObjects[id] {
			return true
		}
		if id, ok := pt.namesAfter[short]; ok && pt.TouchedObjects[id] {
			return true
		}
	}
	return false
}
