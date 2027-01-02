package watchcheck

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// QualifiedName identifies a catalog entry by (namespace ID, object name),
// preventing collisions between identically named objects in different
// namespaces.
type QualifiedName struct {
	Namespace ids.ObjectID
	Name      string
}

// ObjectRef identifies a SQL object reference by explicit schema name
// (defaulting omitted schema to catalog.PublicName) and object name.
type ObjectRef struct {
	Schema string
	Name   string
}

type streamEventPos struct {
	stream ids.ObjectID
	pos    ids.StreamPos
}

// TimelinePoint captures one raw committed WAL entry on a shard BEFORE
// BuildEpochCommits filters catalog-sync entries. No ShardMap epoch is shared
// across shards.
type TimelinePoint struct {
	LSN               logentry.LSN
	CatalogVersion    ids.CatalogVersion
	LeaderTime        time.Time
	CatalogChanged    bool
	NonResultOnly     bool
	HasStreamMutation bool
	HasDLQMutation    bool
	hasDirectStreamOp bool
	TouchedObjects    map[ids.ObjectID]bool
	TouchedNames      map[QualifiedName]bool
	TouchedKeys       map[string]bool
	kvAfter           map[string][]byte
	streamEvents      map[streamEventPos][]byte
	namesAfter        map[QualifiedName]catalog.NameTarget
	nsIDs             map[string]ids.ObjectID
	nsNames           map[ids.ObjectID]string
	descsAfter        map[ids.ObjectID]catalog.Descriptor
}

// RawTimeline holds per-shard raw committed entries ordered by LSN together
// with the reconstructed RefKV projection timeline from the Global Shard and
// observed tenant-type names from catalog descriptors.
type RawTimeline struct {
	ByShard     map[ids.ShardID][]TimelinePoint
	Ref         []TimelinePoint
	TenantTypes map[string]ids.TenantTypeID
}

// ResolvedRefs holds the namespace-qualified names and catalog ObjectIDs
// referenced by a Watch SELECT query (including multi-hop LINK targets,
// subqueries in every clause, streams, consumers, queues, and SHARED tables).
type ResolvedRefs struct {
	Names       []ObjectRef
	Qualified   map[QualifiedName]bool
	ObjectIDs   map[ids.ObjectID]bool
	ReadsShared bool
}

// BuildRawTimeline decodes raw per-shard committed FrameEntry values directly
// before BuildEpochCommits filters catalog-sync entries, reconstructing exact
// local shard and RefKV visibility points.
func BuildRawTimeline(frames []commitlog.FrameEntry) (*RawTimeline, error) {
	grouped := make(map[ids.ShardID][]commitlog.FrameEntry)
	for _, fe := range frames {
		grouped[fe.ShardID] = append(grouped[fe.ShardID], fe)
	}
	tl := &RawTimeline{
		ByShard:     make(map[ids.ShardID][]TimelinePoint, len(grouped)),
		TenantTypes: map[string]ids.TenantTypeID{},
	}
	for _, sid := range slices.Sorted(maps.Keys(grouped)) {
		sframes := slices.Clone(grouped[sid])
		slices.SortFunc(sframes, func(a, b commitlog.FrameEntry) int {
			return cmp.Compare(a.LSN, b.LSN)
		})
		kv := map[string][]byte{}
		streamEvents := map[streamEventPos][]byte{}
		names := map[QualifiedName]catalog.NameTarget{}
		nsIDs := map[string]ids.ObjectID{catalog.PublicName: catalog.PublicID}
		nsNames := map[ids.ObjectID]string{catalog.PublicID: catalog.PublicName}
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
				LSN:            fe.LSN,
				CatalogVersion: catVer,
				LeaderTime:     entry.EntryDate().Time(),
				NonResultOnly:  len(entry.Mutations) > 0,
				TouchedObjects: map[ids.ObjectID]bool{},
				TouchedNames:   map[QualifiedName]bool{},
				TouchedKeys:    map[string]bool{},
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
					if err := recordCatalogMutation(&pt, mut.Key, mut.Value, false, names, nsIDs, nsNames, descs); err != nil {
						return nil, fmt.Errorf("decode catalog mutation on shard %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
					}
					if err := recordDataMutation(&pt, mut.Key); err != nil {
						return nil, fmt.Errorf("decode data mutation on shard %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
					}
				case logentry.TableDelete:
					if isNonResultKind(mut.Key) {
						continue
					}
					pt.NonResultOnly = false
					pt.TouchedKeys[string(mut.Key)] = true
					delete(kv, string(mut.Key))
					if err := recordCatalogMutation(&pt, mut.Key, nil, true, names, nsIDs, nsNames, descs); err != nil {
						return nil, fmt.Errorf("decode catalog delete on shard %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
					}
					if err := recordDataMutation(&pt, mut.Key); err != nil {
						return nil, fmt.Errorf("decode data delete on shard %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
					}
				case logentry.TableDeleteRange:
					if isNonResultRange(mut.Lower, mut.Upper) {
						continue
					}
					pt.NonResultOnly = false
					if err := applyDeleteRange(kv, mut.Lower, mut.Upper, &pt, names, nsIDs, nsNames, descs); err != nil {
						return nil, fmt.Errorf("decode catalog delete range on shard %q at LSN %d: %w", fe.ShardID, fe.LSN, err)
					}
					if overlapsKeyKind(mut.Lower, mut.Upper, keys.Descriptor) || overlapsKeyKind(mut.Lower, mut.Upper, keys.Name) {
						pt.CatalogChanged = true
					}
					if overlapsKeyKind(mut.Lower, mut.Upper, keys.StreamEvent) || overlapsKeyKind(mut.Lower, mut.Upper, keys.EventEntry) {
						pt.HasStreamMutation = true
					}
					if overlapsKeyKind(mut.Lower, mut.Upper, keys.ConsumerState) {
						pt.HasDLQMutation = true
					}
				case logentry.StreamAppend:
					pt.NonResultOnly = false
					pt.HasStreamMutation = true
					pt.hasDirectStreamOp = true
					sid := ids.ObjectID(mut.Stream)
					pt.TouchedObjects[sid] = true
					for i, raw := range mut.Events {
						streamEvents[streamEventPos{stream: sid, pos: mut.Position + ids.StreamPos(i)}] = bytes.Clone(raw)
					}
				case logentry.StreamDelete:
					pt.NonResultOnly = false
					pt.HasStreamMutation = true
					pt.hasDirectStreamOp = true
					sid := ids.ObjectID(mut.Stream)
					pt.TouchedObjects[sid] = true
					deleteStreamEvents(streamEvents, sid, mut)
				}
			}
			pt.kvAfter = cloneKV(kv)
			pt.streamEvents = maps.Clone(streamEvents)
			pt.namesAfter = maps.Clone(names)
			pt.nsIDs = maps.Clone(nsIDs)
			pt.nsNames = maps.Clone(nsNames)
			pt.descsAfter = maps.Clone(descs)
			recordTenantTypes(tl.TenantTypes, pt.namesAfter, pt.nsNames, pt.descsAfter)
			pts = append(pts, pt)
		}
		tl.ByShard[sid] = pts
		if sid == shardmap.GlobalID {
			tl.Ref = pts
		}
	}
	return tl, nil
}

func compareQualifiedName(a, b QualifiedName) int {
	return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
}

func recordTenantTypes(out map[string]ids.TenantTypeID, names map[QualifiedName]catalog.NameTarget, nsNames map[ids.ObjectID]string, descs map[ids.ObjectID]catalog.Descriptor) {
	for _, qn := range slices.SortedFunc(maps.Keys(names), compareQualifiedName) {
		nt := names[qn]
		if nt.Kind != catalog.KindType {
			continue
		}
		d, ok := descs[nt.ID].(*catalog.NominalType)
		if !ok || !d.IsTenant {
			continue
		}
		schema := nsNames[qn.Namespace]
		if schema == "" && qn.Namespace == catalog.PublicID {
			schema = catalog.PublicName
		}
		if schema != "" {
			out[schema+"."+qn.Name] = ids.TenantTypeID(nt.ID)
		}
		out[qn.Name] = ids.TenantTypeID(nt.ID)
	}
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
// keys.NewTable; exhaustruct in golangci-lint (not the Go compiler) fails on a
// new key kind until classified.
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
	JobProgress:       keyKindNonResult,
	TenantJob:         keyKindNonResult,
	TableJobLease:     keyKindNonResult,
	ActiveDmlJob:      keyKindNonResult,
	JobData:           keyKindNonResult,
	RowCell:           keyKindData,
	StampSigningKey:   keyKindData,
	EventEntry:        keyKindStream,
	EventMeta:         keyKindData,
})

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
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
	JobProgress:       0,
	TenantJob:         0,
	TableJobLease:     0,
	ActiveDmlJob:      0,
	JobData:           0,
	RowCell:           2,
	StampSigningKey:   0,
	EventEntry:        0,
	EventMeta:         0,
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

func deleteStreamEvents(events map[streamEventPos][]byte, sid ids.ObjectID, mut logentry.StreamDelete) {
	keys := slices.SortedFunc(maps.Keys(events), func(a, b streamEventPos) int {
		return cmp.Or(cmp.Compare(a.stream, b.stream), cmp.Compare(a.pos, b.pos))
	})
	for _, k := range keys {
		if k.stream != sid {
			continue
		}
		if mut.Drop {
			delete(events, k)
			continue
		}
		for _, r := range mut.Ranges {
			if k.pos >= ids.StreamPos(r.Start) && k.pos < ids.StreamPos(r.End) {
				delete(events, k)
				break
			}
		}
	}
}

func recordCatalogMutation(
	pt *TimelinePoint,
	key, val []byte,
	deleted bool,
	names map[QualifiedName]catalog.NameTarget,
	nsIDs map[string]ids.ObjectID,
	nsNames map[ids.ObjectID]string,
	descs map[ids.ObjectID]catalog.Descriptor,
) error {
	k, ok := keys.KindOf(key)
	if !ok {
		return nil
	}
	cls := keyClasses.Get(k)
	if cls == keyKindDescriptor {
		pt.CatalogChanged = true
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return fmt.Errorf("decode descriptor key: %w", err)
		}
		pt.TouchedObjects[id] = true
		if deleted {
			delete(descs, id)
			return nil
		}
		d, err := catalog.DecodeDescriptor(id, val)
		if err != nil {
			return fmt.Errorf("decode descriptor %d: %w", id, err)
		}
		descs[id] = d
		return nil
	}
	if cls == keyKindName {
		pt.CatalogChanged = true
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return fmt.Errorf("decode name key: %w", err)
		}
		qn := QualifiedName{Namespace: ns, Name: name}
		pt.TouchedNames[qn] = true
		if oldTarget, had := names[qn]; had {
			pt.TouchedObjects[oldTarget.ID] = true
			if deleted && ns == catalog.NoNamespace && oldTarget.Kind == catalog.KindNamespace {
				delete(nsIDs, name)
				delete(nsNames, oldTarget.ID)
			}
		}
		if deleted {
			delete(names, qn)
			return nil
		}
		nt, err := catalog.DecodeNameTarget(val)
		if err != nil {
			return fmt.Errorf("decode name target (%d, %q): %w", ns, name, err)
		}
		names[qn] = nt
		pt.TouchedObjects[nt.ID] = true
		if ns == catalog.NoNamespace && nt.Kind == catalog.KindNamespace {
			nsIDs[name] = nt.ID
			nsNames[nt.ID] = name
		}
	}
	return nil
}

func recordDataMutation(pt *TimelinePoint, key []byte) error {
	k, ok := keys.KindOf(key)
	if !ok {
		return nil
	}
	if cls := keyClasses.Get(k); cls == keyKindStream {
		if k == keys.EventEntry {
			if !eventkey.IsEventTenantStatsKey(key) {
				pt.HasStreamMutation = true
				eid, _, _, err := eventkey.DecodeEventEntryPrefix(key)
				if err != nil {
					return fmt.Errorf("decode event entry prefix: %w", err)
				}
				pt.TouchedObjects[eid] = true
			}
			return nil
		}
		if !streamkey.IsTenantStatsKey(key) {
			pt.HasStreamMutation = true
			sid, _, _, err := streamkey.DecodeStreamEventPrefix(key)
			if err != nil {
				return fmt.Errorf("decode stream event prefix: %w", err)
			}
			pt.TouchedObjects[sid] = true
		}
		return nil
	} else if cls == keyKindConsumer {
		cid, _, _, err := consumerkey.DecodeConsumerStatePrefix(key)
		if err != nil {
			return fmt.Errorf("decode consumer state prefix: %w", err)
		}
		if consumerkey.IsDeadLetterIndexKey(key) {
			pt.HasDLQMutation = true
			pt.TouchedObjects[cid] = true
		}
		return nil
	}
	switch rowObjectIDKinds.Get(k) {
	case 1:
		oid, _, _, err := tablekey.DecodeTableRowPrefix(key, 0)
		if err != nil {
			return fmt.Errorf("decode table row prefix: %w", err)
		}
		pt.TouchedObjects[oid] = true
	case 2:
		oid, ok := decodeKeyencObjectID(key, k.Tag())
		if !ok {
			return fmt.Errorf("decode %s object ID: invalid key", k.Name())
		}
		pt.TouchedObjects[oid] = true
	}
	return nil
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

func applyDeleteRange(
	kv map[string][]byte,
	lower, upper []byte,
	pt *TimelinePoint,
	names map[QualifiedName]catalog.NameTarget,
	nsIDs map[string]ids.ObjectID,
	nsNames map[ids.ObjectID]string,
	descs map[ids.ObjectID]catalog.Descriptor,
) error {
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		kb := []byte(k)
		if bytes.Compare(kb, lower) < 0 {
			continue
		}
		if upper != nil && bytes.Compare(kb, upper) >= 0 {
			continue
		}
		pt.TouchedKeys[k] = true
		if err := recordCatalogMutation(pt, kb, nil, true, names, nsIDs, nsNames, descs); err != nil {
			return err
		}
		if err := recordDataMutation(pt, kb); err != nil {
			return err
		}
		delete(kv, k)
	}
	return nil
}

func cloneKV(in map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(in))
	for _, k := range slices.Sorted(maps.Keys(in)) {
		out[k] = bytes.Clone(in[k])
	}
	return out
}
