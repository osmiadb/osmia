package streamcheck

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type evIndexTuple struct {
	eventID ids.ObjectID
	tenant  string
	hasTen  bool
	seq     ids.StreamSeq
	pos     ids.StreamPos
	size    uint32
}

type evBySeqEntry struct {
	eventID   ids.ObjectID
	tenant    string
	hasTenant bool
	seq       ids.StreamSeq
	pos       ids.StreamPos
	size      uint32
	emittedAt ids.EpochMicros
	ce        *committedEvent
}

type evByEmittedEntry struct {
	eventID   ids.ObjectID
	tenant    string
	hasTenant bool
	seq       ids.StreamSeq
	pos       ids.StreamPos
	size      uint32
	emittedAt ids.EpochMicros
}

type eventState struct {
	names         map[logentry.StreamID]string
	ids           map[string]logentry.StreamID
	defs          map[logentry.StreamID]*catalog.Event
	tables        map[string]*catalog.Table
	dropped       map[logentry.StreamID]bool
	streamLive    map[eventPlace]*committedEvent
	bySeq         map[ids.ShardID]map[string]*evBySeqEntry
	byEmitted     map[ids.ShardID]map[string]*evByEmittedEntry
	bySeqPlace    map[eventPlace]string
	byEmitPlace   map[eventPlace]string
	bytes         map[heldScope]uint64
	shardStats    map[ids.ShardID]map[ids.ObjectID]eventkey.EventShardStats
	diffPending   map[ids.ShardID]map[ids.ObjectID]bool
	pendingRetire map[ids.ShardID]map[ids.ObjectID]map[ids.StreamPos]bool
}

func newEventState() *eventState {
	return &eventState{
		names:         map[logentry.StreamID]string{},
		ids:           map[string]logentry.StreamID{},
		defs:          map[logentry.StreamID]*catalog.Event{},
		tables:        map[string]*catalog.Table{},
		dropped:       map[logentry.StreamID]bool{},
		streamLive:    map[eventPlace]*committedEvent{},
		bySeq:         map[ids.ShardID]map[string]*evBySeqEntry{},
		byEmitted:     map[ids.ShardID]map[string]*evByEmittedEntry{},
		bySeqPlace:    map[eventPlace]string{},
		byEmitPlace:   map[eventPlace]string{},
		bytes:         map[heldScope]uint64{},
		shardStats:    map[ids.ShardID]map[ids.ObjectID]eventkey.EventShardStats{},
		diffPending:   map[ids.ShardID]map[ids.ObjectID]bool{},
		pendingRetire: map[ids.ShardID]map[ids.ObjectID]map[ids.StreamPos]bool{},
	}
}

func (sc *Checker) isEventLogID(id logentry.StreamID) bool {
	if sc.ev == nil {
		return false
	}
	_, ok := sc.ev.names[id]
	return ok
}

func (sc *Checker) isEventLogName(name string) bool {
	if sc.ev == nil {
		return false
	}
	_, ok := sc.ev.ids[name]
	return ok
}

// EventLogID returns the object ID currently bound to EVENT name.
func (sc *Checker) EventLogID(name string) (logentry.StreamID, bool) {
	if sc.ev == nil {
		return 0, false
	}
	id, ok := sc.ev.ids[name]
	return id, ok
}

// EventLogTable returns a cloned event-table shape for EVENT name, if present.
func (sc *Checker) EventLogTable(name string) (catalog.Table, bool) {
	if sc.ev == nil {
		return catalog.Table{}, false
	}
	t := sc.ev.tables[name]
	if t == nil {
		return catalog.Table{}, false
	}
	return *t.Clone(), true
}

func (sc *Checker) eventTenantRef(env Env, tn keyspace.Tenant) (ref string, has bool) {
	id, ok := tn.ID()
	if !ok {
		return "", false
	}
	return env.History.TenantLayout.Ref(tn.TypeID(), id), true
}

func (sc *Checker) applyEventCatalog(ch ApplyChanges) {
	ev := sc.ev
	for _, id := range slices.Sorted(maps.Keys(ch.EventLogs)) {
		d := ch.EventLogs[id]
		if d == nil {
			continue
		}
		ev.defs[logentry.StreamID(id)] = d
		if name, ok := ev.names[logentry.StreamID(id)]; ok {
			ev.tables[name] = sqlmodel.EventTable(id, sqlmodel.EventLogSchema(d))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ch.EventLogNames)) {
		id := ch.EventLogNames[name]
		ev.names[logentry.StreamID(id)] = name
		ev.ids[name] = logentry.StreamID(id)
		delete(ev.dropped, logentry.StreamID(id))
		if d := ev.defs[logentry.StreamID(id)]; d != nil {
			ev.tables[name] = sqlmodel.EventTable(id, sqlmodel.EventLogSchema(d))
		}
	}
	for _, id := range ch.DroppedObjects {
		sid := logentry.StreamID(id)
		name, ok := ev.names[sid]
		if !ok {
			continue
		}
		if ev.ids[name] == sid {
			delete(ev.ids, name)
		}
		ev.dropped[sid] = true
		sc.dropEventLogState(sid)
	}
}

func (sc *Checker) dropEventLogState(sid logentry.StreamID) {
	ev := sc.ev
	objID := ids.ObjectID(sid)
	for _, sh := range slices.Sorted(maps.Keys(ev.bySeq)) {
		for _, k := range slices.Sorted(maps.Keys(ev.bySeq[sh])) {
			if e := ev.bySeq[sh][k]; e.eventID == objID {
				sc.removeEventBySeq(sh, k, e, -1)
			}
		}
	}
	for _, sh := range slices.Sorted(maps.Keys(ev.byEmitted)) {
		for _, k := range slices.Sorted(maps.Keys(ev.byEmitted[sh])) {
			if e := ev.byEmitted[sh][k]; e.eventID == objID {
				delete(ev.byEmitted[sh], k)
				delete(ev.byEmitPlace, eventPlace{shard: sh, stream: sid, pos: uint64(e.pos)})
			}
		}
	}
	for _, p := range slices.SortedFunc(maps.Keys(ev.streamLive), compareEventPlace) {
		if p.stream == sid {
			delete(ev.streamLive, p)
		}
	}
	for _, sh := range slices.Sorted(maps.Keys(ev.diffPending)) {
		delete(ev.diffPending[sh], objID)
	}
	for _, sh := range slices.Sorted(maps.Keys(ev.pendingRetire)) {
		delete(ev.pendingRetire[sh], objID)
	}
}

func compareEventPlace(a, b eventPlace) int {
	if a.shard != b.shard {
		return strings.Compare(string(a.shard), string(b.shard))
	}
	if a.stream != b.stream {
		if a.stream < b.stream {
			return -1
		}
		return 1
	}
	if a.pos < b.pos {
		return -1
	}
	if a.pos > b.pos {
		return 1
	}
	return 0
}

func (sc *Checker) addEventBytes(shard ids.ShardID, eventID ids.ObjectID, hasTenant bool, tenant string, size uint64, touched map[heldScope]bool) {
	ev := sc.ev
	sid := logentry.StreamID(eventID)
	for _, s := range []heldScope{
		{shard: shard, stream: sid},
		{shard: shard, stream: sid, tenant: true, hasTenant: hasTenant, id: tenant},
	} {
		ev.bytes[s] += size
		touched[s] = true
	}
}

func (sc *Checker) subEventBytes(shard ids.ShardID, eventID ids.ObjectID, hasTenant bool, tenant string, size uint64, touched map[heldScope]bool) {
	ev := sc.ev
	sid := logentry.StreamID(eventID)
	for _, s := range []heldScope{
		{shard: shard, stream: sid},
		{shard: shard, stream: sid, tenant: true, hasTenant: hasTenant, id: tenant},
	} {
		ev.bytes[s] -= size
		touched[s] = true
	}
}

func (sc *Checker) removeEventBySeq(shard ids.ShardID, key string, e *evBySeqEntry, removedBy int) {
	ev := sc.ev
	delete(ev.bySeq[shard], key)
	delete(ev.bySeqPlace, eventPlace{shard: shard, stream: logentry.StreamID(e.eventID), pos: uint64(e.pos)})
	if e.ce != nil {
		e.ce.removedAt = max(e.ce.removedAt, sc.lastLSN)
		e.ce.removedBy = removedBy
	}
}

// applyEventEntries validates all 0x2e/0x2f KV mutations and StreamAppend /
// StreamDelete mutations belonging to EVENT objects in one committed entry.
func (sc *Checker) applyEventEntries(
	env Env,
	lsn logentry.LSN,
	i int,
	shard ids.ShardID,
	evAppended []*committedEvent,
	evStreamDeletes []logentry.StreamDelete,
	eventMuts []logentry.Mutation,
) error {
	ev := sc.ev
	touchedBytes := map[heldScope]bool{}
	touchedEvents := map[ids.ObjectID]bool{}
	rangeDelEvents := map[ids.ObjectID]bool{}
	dpDeletedEvents := map[ids.ObjectID]bool{}
	shardStatsPut := map[ids.ObjectID]eventkey.EventShardStats{}
	pointDelBySeq := map[ids.ObjectID][]ids.StreamPos{}
	putSeq := map[evIndexTuple]bool{}
	putEmit := map[evIndexTuple]bool{}
	delSeq := map[evIndexTuple]bool{}
	delEmit := map[evIndexTuple]bool{}
	replacedKeys := map[string]bool{}
	var seenRanges []logentry.TableDeleteRange

	for _, ce := range evAppended {
		if ce.event.HasOrderingKey || ce.event.HasName || ce.event.HasTick {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d appends EVENT record %s with an ordering key, name, or schedule tick", lsn, ce.tag())
		}
		if ce.event.VisibleAt != ce.event.EmittedAt {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d appends EVENT record %s with visible_at %d != emitted_at %d", lsn, ce.tag(), ce.event.VisibleAt, ce.event.EmittedAt)
		}
		touchedEvents[ids.ObjectID(ce.stream)] = true
	}

	for _, m := range eventMuts {
		if p, ok := m.(logentry.TablePut); ok {
			replacedKeys[string(p.Key)] = true
		}
	}

	for _, m := range eventMuts {
		switch m := m.(type) {
		case logentry.TableDeleteRange:
			seenRanges = append(seenRanges, m)
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			for _, k := range slices.Sorted(maps.Keys(ev.bySeq[shard])) {
				if !span.Contains([]byte(k)) {
					continue
				}
				e := ev.bySeq[shard][k]
				sc.subEventBytes(shard, e.eventID, e.hasTenant, e.tenant, uint64(e.size), touchedBytes)
				sc.removeEventBySeq(shard, k, e, i)
				if ev.pendingRetire[shard] == nil {
					ev.pendingRetire[shard] = map[ids.ObjectID]map[ids.StreamPos]bool{}
				}
				if ev.pendingRetire[shard][e.eventID] == nil {
					ev.pendingRetire[shard][e.eventID] = map[ids.StreamPos]bool{}
				}
				ev.pendingRetire[shard][e.eventID][e.pos] = true
				rangeDelEvents[e.eventID] = true
				touchedEvents[e.eventID] = true
			}
			for _, k := range slices.Sorted(maps.Keys(ev.byEmitted[shard])) {
				if !span.Contains([]byte(k)) {
					continue
				}
				e := ev.byEmitted[shard][k]
				delete(ev.byEmitted[shard], k)
				delete(ev.byEmitPlace, eventPlace{shard: shard, stream: logentry.StreamID(e.eventID), pos: uint64(e.pos)})
				touchedEvents[e.eventID] = true
			}
			for _, oid := range slices.Sorted(maps.Keys(ev.diffPending[shard])) {
				if span.Contains(eventkey.EventDiffPendingKey(oid)) {
					delete(ev.diffPending[shard], oid)
					dpDeletedEvents[oid] = true
					touchedEvents[oid] = true
				}
			}

		case logentry.TablePut:
			sc.applyEventPut(env, lsn, shard, m, touchedBytes, touchedEvents, shardStatsPut, putSeq, putEmit)

		case logentry.TableDelete:
			ks := string(m.Key)
			if replacedKeys[ks] || slices.ContainsFunc(seenRanges, func(r logentry.TableDeleteRange) bool {
				return keyspace.Span{Start: r.Lower, End: r.Upper}.Contains(m.Key)
			}) {
				continue
			}
			switch {
			case bytes.HasPrefix(m.Key, keys.EventEntry.Tag()):
				if e := ev.bySeq[shard][ks]; e != nil {
					sc.subEventBytes(shard, e.eventID, e.hasTenant, e.tenant, uint64(e.size), touchedBytes)
					sc.removeEventBySeq(shard, ks, e, i)
					pointDelBySeq[e.eventID] = append(pointDelBySeq[e.eventID], e.pos)
					delSeq[evIndexTuple{eventID: e.eventID, tenant: e.tenant, hasTen: e.hasTenant, seq: e.seq, pos: e.pos, size: e.size}] = true
					touchedEvents[e.eventID] = true
				} else if e := ev.byEmitted[shard][ks]; e != nil {
					delete(ev.byEmitted[shard], ks)
					delete(ev.byEmitPlace, eventPlace{shard: shard, stream: logentry.StreamID(e.eventID), pos: uint64(e.pos)})
					delEmit[evIndexTuple{eventID: e.eventID, tenant: e.tenant, hasTen: e.hasTenant, seq: e.seq, pos: e.pos, size: e.size}] = true
					touchedEvents[e.eventID] = true
				}
			case bytes.HasPrefix(m.Key, keys.EventMeta.Tag()):
				if oid, err := eventkey.DecodeEventDiffPendingKey(m.Key); err == nil {
					delete(ev.diffPending[shard], oid)
					dpDeletedEvents[oid] = true
					touchedEvents[oid] = true
				}
			}
		}
	}

	// Check EventBySeq <-> EventByEmittedAt put and point-delete parity.
	for _, tup := range slices.SortedFunc(maps.Keys(putSeq), compareEvIndexTuple) {
		if !putEmit[tup] {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventBySeq for EVENT %d seq %d pos %d without matching EventByEmittedAt", lsn, tup.eventID, tup.seq, tup.pos)
		}
	}
	for _, tup := range slices.SortedFunc(maps.Keys(putEmit), compareEvIndexTuple) {
		if !putSeq[tup] {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventByEmittedAt for EVENT %d seq %d pos %d without matching EventBySeq", lsn, tup.eventID, tup.seq, tup.pos)
		}
	}
	for _, tup := range slices.SortedFunc(maps.Keys(delSeq), compareEvIndexTuple) {
		if !delEmit[tup] {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d deletes EventBySeq for EVENT %d seq %d pos %d without matching EventByEmittedAt", lsn, tup.eventID, tup.seq, tup.pos)
		}
	}
	for _, tup := range slices.SortedFunc(maps.Keys(delEmit), compareEvIndexTuple) {
		if !delSeq[tup] {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d deletes EventByEmittedAt for EVENT %d seq %d pos %d without matching EventBySeq", lsn, tup.eventID, tup.seq, tup.pos)
		}
	}

	// Invariant (2): every EventBySeq position point-deleted in an EventExpire
	// (autonomous, non-range) entry must be included in that same entry's
	// StreamDelete.
	coversPos := func(oid ids.ObjectID, pos ids.StreamPos) bool {
		sid := logentry.StreamID(oid)
		for _, sd := range evStreamDeletes {
			if sd.Stream != sid {
				continue
			}
			if sd.Drop || slices.ContainsFunc(sd.Ranges, func(r logentry.StreamPosRange) bool { return r.Start <= pos && pos < r.End }) {
				return true
			}
		}
		return false
	}
	for _, oid := range slices.Sorted(maps.Keys(pointDelBySeq)) {
		if ev.dropped[logentry.StreamID(oid)] {
			continue
		}
		for _, pos := range pointDelBySeq[oid] {
			if !coversPos(oid, pos) {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d deletes EventBySeq position %d of EVENT %d without deleting it from the Stream Store in the same entry", lsn, pos, oid)
			}
		}
	}

	// Apply EVENT StreamDelete mutations and enforce Invariant (1): no live
	// EventBySeq or EventByEmittedAt index entry may reference a deleted Stream
	// Store position.
	for _, sd := range evStreamDeletes {
		oid := ids.ObjectID(sd.Stream)
		touchedEvents[oid] = true
		if sd.Drop {
			for _, p := range slices.SortedFunc(maps.Keys(ev.streamLive), compareEventPlace) {
				if p.shard == shard && p.stream == sd.Stream {
					sc.checkStreamDeleteLiveIndex(env, lsn, shard, p)
					delete(ev.streamLive, p)
				}
			}
			delete(ev.pendingRetire[shard], oid)
			continue
		}
		for _, r := range sd.Ranges {
			if r.End == r.Start+1 {
				p := eventPlace{shard: shard, stream: sd.Stream, pos: uint64(r.Start)}
				sc.checkStreamDeleteLiveIndex(env, lsn, shard, p)
				delete(ev.streamLive, p)
				if pr := ev.pendingRetire[shard][oid]; pr != nil {
					delete(pr, r.Start)
					if len(pr) == 0 {
						delete(ev.pendingRetire[shard], oid)
					}
				}
				continue
			}
			for _, p := range slices.SortedFunc(maps.Keys(ev.streamLive), compareEventPlace) {
				if p.shard == shard && p.stream == sd.Stream && uint64(r.Start) <= p.pos && p.pos < uint64(r.End) {
					sc.checkStreamDeleteLiveIndex(env, lsn, shard, p)
					delete(ev.streamLive, p)
				}
			}
			if pr := ev.pendingRetire[shard][oid]; pr != nil {
				for _, pos := range slices.Sorted(maps.Keys(pr)) {
					if r.Start <= pos && pos < r.End {
						delete(pr, pos)
					}
				}
				if len(pr) == 0 {
					delete(ev.pendingRetire[shard], oid)
				}
			}
		}
	}

	// Invariant (3): every range-deleted EventBySeq position must be deleted
	// from the Stream Store by the time EventDiffPendingKey is removed (or in
	// the same entry when shardStats.Count == 0).
	for _, oid := range slices.Sorted(maps.Keys(touchedEvents)) {
		if ev.dropped[logentry.StreamID(oid)] {
			continue
		}
		pending := ev.pendingRetire[shard][oid]
		if len(pending) == 0 {
			continue
		}
		st, hasStats := shardStatsPut[oid]
		if !hasStats {
			st, hasStats = ev.shardStats[shard][oid]
		}
		if rangeDelEvents[oid] && hasStats && st.Count == 0 {
			sample := slices.Min(slices.Collect(maps.Keys(pending)))
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d clears EVENT %d to count 0 but leaves range-deleted position %d live in the Stream Store", lsn, oid, sample)
			continue
		}
		if !ev.diffPending[shard][oid] {
			sample := slices.Min(slices.Collect(maps.Keys(pending)))
			if dpDeletedEvents[oid] {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d removes EventDiffPendingKey for EVENT %d while range-deleted position %d remains live in the Stream Store", lsn, oid, sample)
			} else {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d range-deletes EVENT %d position %d without setting EventDiffPendingKey or deleting it from the Stream Store", lsn, oid, sample)
			}
		}
	}

	// Check EV-9 byte limits for EVENT objects touched in this entry.
	sc.checkEventLogLimits(env, lsn, touchedBytes)

	// Check TX-2 parity between emitted EVENT records and their EventBySeq puts.
	for _, ce := range evAppended {
		p := eventPlace{shard: shard, stream: ce.stream, pos: ce.pos}
		if ce.heldAt == 0 && !rangeDelEvents[ids.ObjectID(ce.stream)] && ev.bySeqPlace[p] == "" && !ev.dropped[ce.stream] && len(seenRanges) == 0 {
			env.Findings.AddViolation("TX-2", "the committed entry at LSN %d appends EVENT record %s without writing EventBySeq", lsn, ce.tag())
		}
	}
	return nil
}

func (sc *Checker) checkEventReturning(env Env, i, j int, e *syntax.Emit, lsn logentry.LSN, res history.StepResult, add func(invariant, format string, args ...any)) {
	op := env.History.Ops[i]
	if len(res.Rows) == 0 {
		return
	}
	idSet := map[string]*committedEvent{}
	seqSet := map[uint64]*committedEvent{}
	for _, ce := range sc.appended[lsn] {
		if sc.ev.names[ce.stream] != e.Stream.Name.Name {
			continue
		}
		idSet[checkcore.EventIDText(ce.event.EventID)] = ce
		seqSet[uint64(ce.event.Seq)] = ce
	}
	colIdx := func(name string) int {
		return slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == name })
	}
	idCol, seqCol, emitCol := colIdx("_event_id"), colIdx("_seq"), colIdx("_emitted_at")
	for _, row := range res.Rows {
		var ce *committedEvent
		if idCol >= 0 && idCol < len(row) && row[idCol].UUID != nil {
			id, err := uuidvalue.Parse(*row[idCol].UUID)
			if err != nil {
				add("EV-1", "statement %d of operation %d returns invalid _event_id %q", j, op.ID, *row[idCol].UUID)
				continue
			}
			ce = idSet[checkcore.EventIDText(id)]
			if ce == nil {
				add("EV-1", "statement %d of operation %d returns _event_id %s absent from commit LSN %d", j, op.ID, checkcore.EventIDText(id), lsn)
				continue
			}
		} else if seqCol >= 0 && seqCol < len(row) && row[seqCol].Uint64 != nil {
			ce = seqSet[*row[seqCol].Uint64]
			if ce == nil {
				add("EV-1", "statement %d of operation %d returns _seq %d absent from commit LSN %d", j, op.ID, *row[seqCol].Uint64, lsn)
				continue
			}
		}
		if ce == nil {
			continue
		}
		if seqCol >= 0 && seqCol < len(row) && row[seqCol].Uint64 != nil && *row[seqCol].Uint64 != uint64(ce.event.Seq) {
			add("EV-1", "statement %d of operation %d returns _seq %d for EVENT record %s, committed entry at LSN %d gives %d", j, op.ID, *row[seqCol].Uint64, ce.tag(), lsn, ce.event.Seq)
		}
		if emitCol >= 0 && emitCol < len(row) && row[emitCol].Timestamp != nil {
			tm, err := history.ParseTimestamp(*row[emitCol].Timestamp)
			if err != nil || ids.EpochMicrosOf(tm) != ce.event.EmittedAt {
				add("EV-1", "statement %d of operation %d returns _emitted_at %q for EVENT record %s, committed entry at LSN %d gives %d", j, op.ID, *row[emitCol].Timestamp, ce.tag(), lsn, ce.event.EmittedAt)
			}
		}
	}
}

func (sc *Checker) applyEventPut(
	env Env,
	lsn logentry.LSN,
	shard ids.ShardID,
	m logentry.TablePut,
	touchedBytes map[heldScope]bool,
	touchedEvents map[ids.ObjectID]bool,
	shardStatsPut map[ids.ObjectID]eventkey.EventShardStats,
	putSeq map[evIndexTuple]bool,
	putEmit map[evIndexTuple]bool,
) {
	ev := sc.ev
	ks := string(m.Key)
	switch {
	case bytes.HasPrefix(m.Key, keys.EventEntry.Tag()):
		if oid, tn, seq, err := eventkey.DecodeEventBySeqKey(m.Key); err == nil {
			val, verr := eventkey.DecodeEventBySeqValue(m.Value)
			if verr != nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventBySeq key %x with undecodable value: %v", lsn, m.Key, verr)
				return
			}
			ref, hasTn := sc.eventTenantRef(env, tn)
			p := eventPlace{shard: shard, stream: logentry.StreamID(oid), pos: uint64(val.Pos)}
			ce := ev.streamLive[p]
			if ce == nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventBySeq for EVENT %d seq %d pointing to non-live Stream Store position %d on shard %q", lsn, oid, seq, val.Pos, shard)
			} else {
				if ce.event.Seq != seq {
					env.Findings.AddViolation("EV-1", "the committed entry at LSN %d writes EventBySeq seq %d for EVENT %d record %s with seq %d", lsn, seq, oid, ce.tag(), ce.event.Seq)
				}
				ce.heldAt = lsn
			}
			if ev.bySeq[shard] == nil {
				ev.bySeq[shard] = map[string]*evBySeqEntry{}
			}
			if old := ev.bySeq[shard][ks]; old != nil {
				sc.subEventBytes(shard, old.eventID, old.hasTenant, old.tenant, uint64(old.size), touchedBytes)
			}
			ev.bySeq[shard][ks] = &evBySeqEntry{
				eventID: oid, tenant: ref, hasTenant: hasTn, seq: seq, pos: val.Pos, size: val.Size, emittedAt: val.EmittedAt, ce: ce,
			}
			ev.bySeqPlace[p] = ks
			sc.addEventBytes(shard, oid, hasTenantOrFalse(hasTn), ref, uint64(val.Size), touchedBytes)
			putSeq[evIndexTuple{eventID: oid, tenant: ref, hasTen: hasTn, seq: seq, pos: val.Pos, size: val.Size}] = true
			touchedEvents[oid] = true
			return
		}
		if oid, tn, emittedAt, seq, err := eventkey.DecodeEventByEmittedAtKey(m.Key); err == nil {
			val, verr := eventkey.DecodeEventByEmittedAtValue(m.Value)
			if verr != nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventByEmittedAt key %x with undecodable value: %v", lsn, m.Key, verr)
				return
			}
			ref, hasTn := sc.eventTenantRef(env, tn)
			p := eventPlace{shard: shard, stream: logentry.StreamID(oid), pos: uint64(val.Pos)}
			if ev.streamLive[p] == nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventByEmittedAt for EVENT %d seq %d pointing to non-live Stream Store position %d on shard %q", lsn, oid, seq, val.Pos, shard)
			}
			if ev.byEmitted[shard] == nil {
				ev.byEmitted[shard] = map[string]*evByEmittedEntry{}
			}
			ev.byEmitted[shard][ks] = &evByEmittedEntry{
				eventID: oid, tenant: ref, hasTenant: hasTn, seq: seq, pos: val.Pos, size: val.Size, emittedAt: emittedAt,
			}
			ev.byEmitPlace[p] = ks
			putEmit[evIndexTuple{eventID: oid, tenant: ref, hasTen: hasTn, seq: seq, pos: val.Pos, size: val.Size}] = true
			touchedEvents[oid] = true
		}

	case bytes.HasPrefix(m.Key, keys.EventMeta.Tag()):
		if oid, err := eventkey.DecodeEventShardStatsKey(m.Key); err == nil {
			st, derr := eventkey.DecodeEventShardStats(m.Value)
			if derr != nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventShardStats key %x with undecodable value: %v", lsn, m.Key, derr)
				return
			}
			if ev.shardStats[shard] == nil {
				ev.shardStats[shard] = map[ids.ObjectID]eventkey.EventShardStats{}
			}
			ev.shardStats[shard][oid] = st
			shardStatsPut[oid] = st
			touchedEvents[oid] = true
			return
		}
		if oid, err := eventkey.DecodeEventDiffPendingKey(m.Key); err == nil {
			if _, derr := eventkey.DecodeEventDiffPending(m.Value); derr != nil {
				env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes EventDiffPending key %x with undecodable value: %v", lsn, m.Key, derr)
				return
			}
			if ev.diffPending[shard] == nil {
				ev.diffPending[shard] = map[ids.ObjectID]bool{}
			}
			ev.diffPending[shard][oid] = true
			touchedEvents[oid] = true
		}
	}
}

func hasTenantOrFalse(v bool) bool { return v }

func (sc *Checker) checkStreamDeleteLiveIndex(env Env, lsn logentry.LSN, shard ids.ShardID, p eventPlace) {
	if key := sc.ev.bySeqPlace[p]; key != "" {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d deletes Stream Store position %d of EVENT %d on shard %q while EventBySeq key %x is still live", lsn, p.pos, p.stream, shard, key)
	}
	if key := sc.ev.byEmitPlace[p]; key != "" {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d deletes Stream Store position %d of EVENT %d on shard %q while EventByEmittedAt key %x is still live", lsn, p.pos, p.stream, shard, key)
	}
}

func (sc *Checker) checkEventLogLimits(env Env, lsn logentry.LSN, touched map[heldScope]bool) {
	ev := sc.ev
	for _, s := range slices.SortedFunc(maps.Keys(touched), func(a, b heldScope) int {
		return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
	}) {
		d := ev.defs[s.stream]
		if d == nil {
			continue
		}
		n := ev.bytes[s]
		name := ev.names[s.stream]
		if !s.tenant {
			if ms, ok := d.MaxSize.Get(); ok && ms > 0 && n > ms {
				env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, EVENT %s holds %d bytes on shard %q, more than its max_bytes of %d bytes", lsn, name, n, s.shard, ms)
			}
		} else if s.hasTenant {
			if mpt, ok := d.MaxSizePerTenant.Get(); ok && mpt > 0 && n > mpt {
				env.Findings.AddViolation("EV-9", "after the committed entry at LSN %d, EVENT %s holds %d bytes of tenant %s, more than its max_bytes_per_tenant of %d bytes", lsn, name, n, s.id, mpt)
			}
		}
	}
}

func compareEvIndexTuple(a, b evIndexTuple) int {
	if a.eventID != b.eventID {
		if a.eventID < b.eventID {
			return -1
		}
		return 1
	}
	if a.hasTen != b.hasTen {
		if !a.hasTen {
			return -1
		}
		return 1
	}
	if a.tenant != b.tenant {
		return strings.Compare(a.tenant, b.tenant)
	}
	if a.seq != b.seq {
		if a.seq < b.seq {
			return -1
		}
		return 1
	}
	if a.pos != b.pos {
		if a.pos < b.pos {
			return -1
		}
		return 1
	}
	if a.size < b.size {
		return -1
	}
	if a.size > b.size {
		return 1
	}
	return 0
}

func (sc *Checker) eventLiveNow(ce *committedEvent) bool {
	if ce.heldAt == 0 || ce.removedAt != 0 {
		return false
	}
	return sc.ev.bySeqPlace[eventPlace{shard: ce.shard, stream: ce.stream, pos: ce.pos}] != ""
}

// ReadLogEvents decodes rows returned by SELECT * FROM <event>.
func ReadLogEvents(res history.StepResult, t *catalog.Table) ([]ReadEvent, error) {
	col := func(name string) int {
		return slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == name })
	}
	idx := map[string]int{}
	for _, name := range []string{"_event_id", "_seq", "_emitted_at", "_headers"} {
		if idx[name] = col(name); idx[name] < 0 {
			return nil, fmt.Errorf("the result has no column %s", name)
		}
	}
	for _, name := range []string{"type", "g", "payload"} {
		idx[name] = col(name)
	}
	var defined []string
	if t != nil {
		for _, c := range t.Columns {
			defined = append(defined, c.Name)
			idx[c.Name] = col(c.Name)
		}
	}
	var out []ReadEvent
	for _, row := range res.Rows {
		get := func(name string) history.Value {
			if idx[name] < 0 {
				return history.NullValue()
			}
			return row[idx[name]]
		}
		var e ReadEvent
		if v := get("_event_id"); v.UUID != nil {
			id, err := uuidvalue.Parse(*v.UUID)
			if err != nil {
				return nil, err
			}
			e.ID = checkcore.EventIDText(id)
		} else {
			return nil, errors.New("the event_id is not a UUID")
		}
		if v := get("_seq"); v.Uint64 != nil {
			e.Seq = *v.Uint64
		} else {
			return nil, errors.New("the seq is not a UINT64")
		}
		if v := get("_emitted_at"); v.Timestamp != nil {
			tm, err := history.ParseTimestamp(*v.Timestamp)
			if err != nil {
				return nil, err
			}
			e.emitted = tm.UnixMicro()
			e.Visible = e.emitted
		} else {
			return nil, errors.New("the emitted_at is not a TIMESTAMP")
		}
		if v := get("type"); v.String != nil {
			e.typ = *v.String
		} else if idx["type"] >= 0 {
			return nil, errors.New("the type is not a STRING")
		}
		if v := get("g"); v.String != nil {
			e.hasTenant, e.tenant = true, *v.String
		} else if !v.IsNull() {
			return nil, fmt.Errorf("a value of the kind %s in place of a Nullable(STRING)", sqlmodel.KindOf(v))
		}
		v := get("_headers")
		if v.Map == nil {
			return nil, errors.New("the headers are not a Map")
		}
		var err error
		if e.headers, err = checkcore.MapHeaders(*v.Map); err != nil {
			return nil, err
		}
		if v := get("payload"); v.Bytes != nil {
			b, derr := hex.DecodeString(*v.Bytes)
			if derr != nil {
				return nil, derr
			}
			e.payload = string(b)
		} else if idx["payload"] >= 0 {
			return nil, errors.New("the payload is not BYTES")
		}
		var values []history.Value
		for _, name := range defined {
			values = append(values, get(name))
		}
		e.cols = namedValuesText(defined, values)
		out = append(out, e)
	}
	return out, nil
}

func eventLogTypePayload(t *catalog.Table, values []history.Value) (typ, payload string) {
	if k, ok := t.ColumnIndexByName("type"); ok && int(k) < len(values) && values[k].String != nil {
		typ = *values[k].String
	}
	if k, ok := t.ColumnIndexByName("payload"); ok && int(k) < len(values) && values[k].Bytes != nil {
		b, err := hex.DecodeString(*values[k].Bytes)
		if err != nil {
			payload = "<a payload that does not decode>"
		} else {
			payload = string(b)
		}
	}
	return typ, payload
}

func stripEventHeaders(s *syntax.Emit, params []history.Value) (stripped *syntax.Emit, hdrText string, hasHdr bool) {
	stripped, colIdx := checkcore.StripEmitHeaders(s)
	if colIdx < 0 {
		return s, "", false
	}
	if len(s.Values) > 0 && colIdx < len(s.Values[0]) {
		if p, ok := s.Values[0][colIdx].(*syntax.Param); ok {
			if v, ok := sqlmodel.ParamOf(params, p); ok && v.Map != nil {
				if txt, err := checkcore.MapHeaders(*v.Map); err == nil {
					hdrText, hasHdr = txt, true
				}
			}
		}
	}
	return stripped, hdrText, hasHdr
}

func (sc *Checker) loadEventLogEmits(env Env, i, j int, w wantEvent, s *syntax.Emit, params []history.Value) (ws []wantEvent, unmodeled bool, err error) {
	op := env.History.Ops[i]
	if s.Query != nil {
		return nil, true, nil
	}
	if stripped, hdrText, hasHdr := stripEventHeaders(s, params); hasHdr {
		s = stripped
		w.Headers = hdrText
	} else if slices.ContainsFunc(s.Columns, func(id *syntax.Ident) bool { return id.Name == "_headers" }) {
		return nil, true, nil
	}
	t := sc.ev.tables[w.Stream]
	if t == nil {
		w.Payload = fmt.Sprintf("<an EMIT to EVENT %s, which has no definition>", w.Stream)
		return []wantEvent{w}, false, nil
	}
	opTn, _ := op.Request.Tenant.Get()
	if s.OnRowErrorSkip {
		rows, err := checkcore.EmitRowOutcomes(env.Model, t, s, params, opTn)
		if sqlmodel.NotRun(err) {
			return nil, true, nil
		}
		if err != nil {
			return nil, false, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		var out []wantEvent
		for k, r := range rows {
			if r.Failed {
				continue
			}
			e := checkcore.RowEvent(t, w, r.Values)
			e.Vis.Row, e.Vis.Skips = k, true
			out = append(out, e)
		}
		return out, false, nil
	}
	rows, err := checkcore.EmitRows(env.Model, t, s, params, opTn)
	if sqlmodel.NotRun(err) {
		return nil, true, nil
	}
	if err != nil {
		w.Payload = fmt.Sprintf("<an EMIT that fails on the definition of EVENT %s: %v>", w.Stream, err)
		return []wantEvent{w}, false, nil
	}
	out := make([]wantEvent, len(rows))
	for k, row := range rows {
		out[k] = checkcore.RowEvent(t, w, row)
	}
	return out, false, nil
}
