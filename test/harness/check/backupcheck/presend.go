package backupcheck

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// PreSendEntry is one committed log entry with its shard and timestamp for
// standalone OP-2 pre-send verification.
type PreSendEntry struct {
	Shard ids.ShardID
	Time  backupfmt.UnixNanos
	Entry logentry.Entry
}

// PreSendInput supplies a reconstructed backup prefix and decoded committed
// entries (plus optional restored state machines) for OP-2 pre-send checking.
type PreSendInput struct {
	Prefix   history.BackupPrefix
	Layout   sqlmodel.TenantLayout
	Entries  []PreSendEntry
	Restored []*statemachine.Machine
	CutTime  opt.Val[backupfmt.UnixNanos]
	Findings *checkcore.Findings
}

// CheckPreSend verifies every pre-send record and marker in in.Prefix against
// decoded committed entries in in.Entries (and optional in.Restored state
// machines), reporting OP-2 violations on missing or mismatched data.
func CheckPreSend(in PreSendInput) error {
	_, err := checkPreSendWithWork(in)
	return err
}

func checkPreSendWithWork(in PreSendInput) (uint64, error) {
	if in.Findings == nil {
		return 0, errors.New("backupcheck: Findings is nil")
	}
	v := newPreSendVerifier(in.Layout, in.CutTime)
	catErr, obsErr := v.ingestArchive(nil, nil, in.Entries)
	if catErr != nil {
		return 0, fmt.Errorf("backupcheck: %w", catErr)
	}
	if obsErr != nil {
		in.Findings.AddViolation("OP-2", "%v", obsErr)
		return 0, nil
	}
	for _, m := range in.Restored {
		if err := v.ingestRestored(m); err != nil {
			in.Findings.AddViolation("OP-2", "decode restored state machine for pre-send check: %v", err)
			return 0, nil
		}
	}
	v.verify(in.Prefix, in.Findings)
	work := v.archObs.work + v.verifyWork
	if v.restObs != nil {
		work += v.restObs.work
	}
	return work, nil
}

type preSendVerifier struct {
	layout             sqlmodel.TenantLayout
	cutTime            opt.Val[backupfmt.UnixNanos]
	cat                *preSendCatalog
	archObs            *observedBackupState
	restObs            *observedBackupState
	sawCausalPairSplit bool
	verifyWork         uint64
}

func newPreSendVerifier(layout sqlmodel.TenantLayout, cutTime opt.Val[backupfmt.UnixNanos]) *preSendVerifier {
	return &preSendVerifier{
		layout:  layout,
		cutTime: cutTime,
		cat:     newPreSendCatalog(),
		archObs: newObservedBackupState(),
	}
}

func (v *preSendVerifier) ingestArchive(catMachines, archMachines []*statemachine.Machine, entries []PreSendEntry) (catErr, obsErr error) {
	cut, hasCut := v.cutTime.Get()
	for _, m := range catMachines {
		if err := v.cat.ingestMachine(m); err != nil {
			return err, nil
		}
	}
	for _, pe := range entries {
		if hasCut && pe.Time > cut {
			continue
		}
		if err := v.cat.ingestMutations(pe.Entry.Mutations); err != nil {
			return fmt.Errorf("decode pre-send catalog from shard %q LSN %d: %w", pe.Shard, pe.Entry.LSN, err), nil
		}
	}
	for _, m := range archMachines {
		if err := v.archObs.ingestMachine(v.cat, v.layout, m); err != nil {
			return nil, err
		}
	}
	for _, pe := range entries {
		if hasCut && pe.Time > cut {
			continue
		}
		if err := v.archObs.ingestMutations(v.cat, v.layout, pe.Shard, pe.Entry.Mutations); err != nil {
			return nil, fmt.Errorf("decode committed entry on shard %q LSN %d for pre-send check: %w", pe.Shard, pe.Entry.LSN, err)
		}
	}
	return nil, nil
}

func (v *preSendVerifier) ingestRestored(m *statemachine.Machine) error {
	if v.restObs == nil {
		v.restObs = newObservedBackupState()
	}
	tables, _ := m.Layers()
	if err := codec.VerifyRowCells(tables.Scan, tables.Get); err != nil {
		return err
	}
	return v.restObs.ingestMachine(v.cat, v.layout, m)
}

func (v *preSendVerifier) verify(prefix history.BackupPrefix, findings *checkcore.Findings) {
	v.verifyWork = verifyPreSend(prefix, v.cutTime, v.cat, v.archObs, v.restObs, findings)
	split, pairWork := verifyCausalPairs(prefix.CausalPairs, v.cat, v.archObs, v.restObs, findings)
	v.sawCausalPairSplit = split
	v.verifyWork += pairWork
}

func verifyCausalPairs(
	pairs []history.BackupCausalPairRecord,
	cat *preSendCatalog,
	archObs *observedBackupState,
	restObs *observedBackupState,
	findings *checkcore.Findings,
) (sawSplit bool, work uint64) {
	checkSide := func(side string, obs *observedBackupState, incomplete *bool, incompleteIdx *int, i int, pair history.BackupCausalPairRecord) (hasFirst, anySecond bool) {
		firstWant := tableWriteObs{tenant: pair.First.Tenant, table: pair.First.Table, key: pair.First.Key, value: pair.First.Value}
		firstMkWant := markerObs{tenant: pair.First.Tenant, marker: pair.FirstMarker}
		secondWant := tableWriteObs{tenant: pair.Second.Tenant, table: pair.Second.Table, key: pair.Second.Key, value: pair.Second.Value}
		secondMkWant := markerObs{tenant: pair.Second.Tenant, marker: pair.SecondMarker}

		firstRow := obs.tableWrites[firstWant]
		firstMk := obs.markers[firstMkWant]
		if firstRow != firstMk {
			findings.AddViolation("OP-2", "causal pair %d first write (%s key=%d value=%q) and marker %d disagree in %s (row=%t marker=%t)", i, pair.First.Table, pair.First.Key, pair.First.Value, pair.FirstMarker, side, firstRow, firstMk)
		}
		secondRow := obs.tableWrites[secondWant]
		secondMk := obs.markers[secondMkWant]
		if secondRow != secondMk {
			findings.AddViolation("OP-2", "causal pair %d second write (%s key=%d value=%q) and marker %d disagree in %s (row=%t marker=%t)", i, pair.Second.Table, pair.Second.Key, pair.Second.Value, pair.SecondMarker, side, secondRow, secondMk)
		}
		hasFirst = firstRow && firstMk
		hasSecond := secondRow && secondMk
		anyFirst := firstRow || firstMk
		anySecond = secondRow || secondMk
		if anySecond && !hasFirst {
			findings.AddViolation("OP-2", "causal pair %d second write (%s key=%d) present without first write (%s key=%d) in %s", i, pair.Second.Table, pair.Second.Key, pair.First.Table, pair.First.Key, side)
		}
		if (anyFirst || anySecond) && *incomplete {
			findings.AddViolation("OP-2", "causal pair %d present in %s while earlier pair %d is incomplete", i, side, *incompleteIdx)
		}
		if !hasFirst || !hasSecond {
			if !*incomplete {
				*incomplete = true
				*incompleteIdx = i
			}
		}
		return hasFirst, anySecond
	}
	var archIncomplete, restIncomplete bool
	archIncompleteIdx, restIncompleteIdx := -1, -1
	for i, pair := range pairs {
		work++
		if err := pair.Validate(); err != nil {
			findings.AddViolation("OP-2", "causal pair %d invalid: %v", i, err)
			return sawSplit, work
		}
		if cat.tableByName[pair.First.Table] == nil || cat.tableByName[pair.Second.Table] == nil {
			findings.AddViolation("OP-2", "causal pair %d references unknown table %q or %q", i, pair.First.Table, pair.Second.Table)
			return sawSplit, work
		}
		checkSide("backup archive", archObs, &archIncomplete, &archIncompleteIdx, i, pair)
		if restObs == nil {
			continue
		}
		if hasFirst, anySecond := checkSide("restored database", restObs, &restIncomplete, &restIncompleteIdx, i, pair); hasFirst && !anySecond {
			sawSplit = true
		}
	}
	return sawSplit, work
}

type preSendCatalog struct {
	names          map[string]catalog.NameTarget
	tableByID      map[ids.ObjectID]*catalog.Table
	streamByID     map[ids.ObjectID]*catalog.Stream
	eventByID      map[ids.ObjectID]*catalog.Event
	scheduleByID   map[ids.ObjectID]*catalog.Schedule
	tableByName    map[string]*catalog.Table
	streamByName   map[string]*catalog.Stream
	eventByName    map[string]*catalog.Event
	scheduleByName map[string]*catalog.Schedule
}

func newPreSendCatalog() *preSendCatalog {
	return &preSendCatalog{
		names:          map[string]catalog.NameTarget{},
		tableByID:      map[ids.ObjectID]*catalog.Table{},
		streamByID:     map[ids.ObjectID]*catalog.Stream{},
		eventByID:      map[ids.ObjectID]*catalog.Event{},
		scheduleByID:   map[ids.ObjectID]*catalog.Schedule{},
		tableByName:    map[string]*catalog.Table{},
		streamByName:   map[string]*catalog.Stream{},
		eventByName:    map[string]*catalog.Event{},
		scheduleByName: map[string]*catalog.Schedule{},
	}
}

func (c *preSendCatalog) putKV(key, val []byte) error {
	switch {
	case bytes.HasPrefix(key, keys.Name.Tag()):
		ns, name, err := catalog.DecodeNameKey(key)
		if err != nil {
			return err
		}
		if ns != catalog.PublicID {
			return nil
		}
		target, err := catalog.DecodeNameTarget(val)
		if err != nil {
			return err
		}
		c.names[name] = target
		c.link(name, target)
	case bytes.HasPrefix(key, keys.Descriptor.Tag()):
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		desc, err := catalog.DecodeDescriptor(id, val)
		if err != nil {
			return err
		}
		switch d := desc.(type) {
		case *catalog.Table:
			c.tableByID[id] = d
		case *catalog.Stream:
			c.streamByID[id] = d
		case *catalog.Event:
			c.eventByID[id] = d
		case *catalog.Schedule:
			c.scheduleByID[id] = d
		case *catalog.Namespace, *catalog.NominalType, *catalog.Queue, *catalog.Consumer:
		}
		for _, name := range slices.Sorted(maps.Keys(c.names)) {
			target := c.names[name]
			if target.ID == id {
				c.link(name, target)
			}
		}
	}
	return nil
}

func (c *preSendCatalog) link(name string, target catalog.NameTarget) {
	switch target.Kind {
	case catalog.KindTable:
		if d := c.tableByID[target.ID]; d != nil {
			c.tableByName[name] = d
		}
	case catalog.KindStream:
		if d := c.streamByID[target.ID]; d != nil {
			c.streamByName[name] = d
		}
	case catalog.KindEvent:
		if d := c.eventByID[target.ID]; d != nil {
			c.eventByName[name] = d
		}
	case catalog.KindSchedule:
		if d := c.scheduleByID[target.ID]; d != nil {
			c.scheduleByName[name] = d
		}
	case catalog.KindNamespace, catalog.KindConsumer, catalog.KindType, catalog.KindQueue:
	}
}

func (c *preSendCatalog) ingestMutations(muts []logentry.Mutation) error {
	for _, mut := range muts {
		put, ok := mut.(logentry.TablePut)
		if !ok {
			continue
		}
		if err := c.putKV(put.Key, put.Value); err != nil {
			return err
		}
	}
	return nil
}

func (c *preSendCatalog) ingestMachine(m *statemachine.Machine) error {
	tables, _ := m.Layers()
	return tables.Scan(nil, nil, func(k, v []byte) error {
		return c.putKV(k, v)
	})
}

type tableWriteObs struct {
	tenant opt.Val[string]
	table  string
	key    int64
	value  string
}

type sharedReadWriteObs struct {
	tenant   string
	table    string
	key      int64
	value    string
	refTable string
	refKey   int64
}

type streamEmitObs struct {
	tenant  string
	stream  string
	payload string
}

type eventEmitObs struct {
	tenant  opt.Val[string]
	event   string
	payload string
}

type evPosKey struct {
	shard  ids.ShardID
	stream logentry.StreamID
	pos    logentry.StreamPos
}

type evLocalPosKey struct {
	stream logentry.StreamID
	pos    logentry.StreamPos
}

type evBySeqRef struct {
	eventID ids.ObjectID
	tenant  keyspace.Tenant
	pos     ids.StreamPos
}

type outboxEmitObs struct {
	tenant    string
	dstTenant string
	stream    string
	payload   string
}

type markerObs struct {
	tenant opt.Val[string]
	marker int64
}

type manualTriggerObs struct {
	schedule string
	marker   int64
}

type observedBackupState struct {
	tableWrites map[tableWriteObs]bool
	sharedRW    map[sharedReadWriteObs]bool
	streamEmits map[streamEmitObs]bool
	eventEmits  map[eventEmitObs]bool
	evPayloads  map[evPosKey][]byte
	evBySeq     map[ids.ShardID]map[string]evBySeqRef
	outboxEmits map[outboxEmitObs]bool
	// manualTriggers records each (schedule, global marker) pair committed in
	// the same entry; unmarkedTriggers counts manual tick events committed in
	// entries that wrote no global marker.
	manualTriggers   map[manualTriggerObs]bool
	unmarkedTriggers map[string]int
	markers          map[markerObs]bool
	work             uint64
}

func newObservedBackupState() *observedBackupState {
	return &observedBackupState{
		tableWrites:      map[tableWriteObs]bool{},
		sharedRW:         map[sharedReadWriteObs]bool{},
		streamEmits:      map[streamEmitObs]bool{},
		eventEmits:       map[eventEmitObs]bool{},
		evPayloads:       map[evPosKey][]byte{},
		evBySeq:          map[ids.ShardID]map[string]evBySeqRef{},
		outboxEmits:      map[outboxEmitObs]bool{},
		manualTriggers:   map[manualTriggerObs]bool{},
		unmarkedTriggers: map[string]int{},
		markers:          map[markerObs]bool{},
	}
}

func (o *observedBackupState) ingestMutations(cat *preSendCatalog, layout sqlmodel.TenantLayout, shard ids.ShardID, muts []logentry.Mutation) error {
	var entryMarkers []int64
	var entryTriggers []string
	var newEvBySeq []evBySeqRef
	bySeq := o.evBySeq[shard]
	ensureBySeq := func() map[string]evBySeqRef {
		if bySeq == nil {
			bySeq = map[string]evBySeqRef{}
			o.evBySeq[shard] = bySeq
		}
		return bySeq
	}
	for _, mut := range muts {
		switch m := mut.(type) {
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			for _, k := range slices.Sorted(maps.Keys(bySeq)) {
				if span.Contains([]byte(k)) {
					delete(bySeq, k)
				}
			}
		case logentry.TableDelete:
			delete(bySeq, string(m.Key))
		case logentry.TablePut:
			if bytes.HasPrefix(m.Key, keys.EventEntry.Tag()) {
				if ref, ok := o.recordEventBySeq(cat, ensureBySeq(), m.Key, m.Value); ok {
					newEvBySeq = append(newEvBySeq, ref)
				}
				continue
			}
			mk, err := o.ingestKV(cat, layout, m.Key, m.Value)
			if err != nil {
				return err
			}
			if id, ok := mk.Get(); ok {
				entryMarkers = append(entryMarkers, id)
			}
		case logentry.StreamAppend:
			isEv := cat.eventByID[ids.ObjectID(m.Stream)] != nil
			for idx, raw := range m.Events {
				if isEv {
					o.work++
					o.evPayloads[evPosKey{shard: shard, stream: m.Stream, pos: m.Position + logentry.StreamPos(idx)}] = raw
					continue
				}
				sched, err := o.ingestStreamEvent(cat, layout, m.Stream, raw)
				if err != nil {
					return err
				}
				if name, ok := sched.Get(); ok {
					entryTriggers = append(entryTriggers, name)
				}
			}
		}
	}
	for _, ref := range newEvBySeq {
		o.work++
		raw, ok := o.evPayloads[evPosKey{shard: shard, stream: logentry.StreamID(ref.eventID), pos: logentry.StreamPos(ref.pos)}]
		if !ok {
			continue
		}
		if err := o.resolveEventEmit(cat, layout, ref, raw); err != nil {
			return err
		}
	}
	for _, sched := range entryTriggers {
		if len(entryMarkers) == 0 {
			o.unmarkedTriggers[sched]++
			continue
		}
		for _, mk := range entryMarkers {
			o.manualTriggers[manualTriggerObs{schedule: sched, marker: mk}] = true
		}
	}
	return nil
}

func (o *observedBackupState) ingestMachine(cat *preSendCatalog, layout sqlmodel.TenantLayout, m *statemachine.Machine) error {
	tables, streams := m.Layers()
	evBySeq := map[string]evBySeqRef{}
	evPayloads := map[evLocalPosKey][]byte{}
	if err := tables.Scan(nil, nil, func(k, v []byte) error {
		if bytes.HasPrefix(k, keys.EventEntry.Tag()) {
			o.recordEventBySeq(cat, evBySeq, k, v)
			return nil
		}
		_, err := o.ingestKV(cat, layout, k, v)
		return err
	}); err != nil {
		return err
	}
	if streams == nil {
		return nil
	}
	// A state machine snapshot does not retain entry boundaries, so manual
	// trigger ticks are ignored here and verified per entry in ingestMutations.
	for _, sid := range streams.Streams() {
		isEv := cat.eventByID[ids.ObjectID(sid)] != nil
		if err := streams.Scan(sid, func(pos logentry.StreamPos, raw []byte) error {
			if isEv {
				o.work++
				evPayloads[evLocalPosKey{stream: sid, pos: pos}] = bytes.Clone(raw)
				return nil
			}
			_, err := o.ingestStreamEvent(cat, layout, sid, raw)
			return err
		}); err != nil {
			return err
		}
	}
	for _, k := range slices.Sorted(maps.Keys(evBySeq)) {
		ref := evBySeq[k]
		o.work++
		raw, ok := evPayloads[evLocalPosKey{stream: logentry.StreamID(ref.eventID), pos: logentry.StreamPos(ref.pos)}]
		if !ok {
			continue
		}
		if err := o.resolveEventEmit(cat, layout, ref, raw); err != nil {
			return err
		}
	}
	return nil
}

func (o *observedBackupState) ingestKV(cat *preSendCatalog, layout sqlmodel.TenantLayout, key, val []byte) (opt.Val[int64], error) {
	switch {
	case bytes.HasPrefix(key, keys.TableRow.Tag()):
		tid, err := checkcore.RowTable(key)
		if err != nil {
			return opt.None[int64](), nil
		}
		def := cat.tableByID[tid]
		if def == nil {
			return opt.None[int64](), nil
		}
		name, ok := cat.tableName(tid)
		if !ok {
			return opt.None[int64](), nil
		}
		nb := codec.NewNeed(len(def.Columns))
		for _, cname := range []string{"id", "label", "cfg_k"} {
			if pos, ok := def.ColumnIndexByName(cname); ok {
				nb.Value(int(pos))
			}
		}
		_, row, _, err := checkcore.DecodeRowValues(def, key, val, nil, nb.Build())
		if err != nil {
			return opt.None[int64](), fmt.Errorf("decode row of table %s: %w", name, err)
		}
		var tn opt.Val[string]
		if def.HasTenant() {
			if ref, ok := layout.RowTenant(def, row); ok {
				tn = opt.Some(ref)
			}
		}
		if name == workload.MarkerTable || name == workload.TenantMarkerTable {
			if id, ok := int64Col(def, row, "id"); ok {
				o.markers[markerObs{tenant: tn, marker: id}] = true
				if name == workload.MarkerTable {
					return opt.Some(id), nil
				}
			}
			return opt.None[int64](), nil
		}
		if len(def.PrimaryKey.Columns) == 1 {
			pkCol, found := def.ColumnIndex(def.PrimaryKey.Columns[0])
			if found && row[pkCol].Int64 != nil {
				pkVal := *row[pkCol].Int64
				if lbl, ok := stringCol(def, row, "label"); ok {
					o.tableWrites[tableWriteObs{tenant: tn, table: name, key: pkVal, value: lbl}] = true
					if cfgK, ok := int64Col(def, row, "cfg_k"); ok {
						if tenantStr, hasTN := tn.Get(); hasTN {
							o.sharedRW[sharedReadWriteObs{
								tenant:   tenantStr,
								table:    name,
								key:      pkVal,
								value:    lbl,
								refTable: workload.BackupSharedTable,
								refKey:   cfgK,
							}] = true
						}
					}
				}
			}
		}
	case bytes.HasPrefix(key, keys.OutboxPayload.Tag()):
		_, grp, _, err := outboxkey.DecodeOutboxPayloadKey(key)
		if err != nil {
			return opt.None[int64](), fmt.Errorf("decode outbox_payload key: %w", err)
		}
		p, err := outboxkey.DecodeOutboxPayload(val)
		if err != nil {
			return opt.None[int64](), fmt.Errorf("decode outbox_payload value: %w", err)
		}
		def := cat.streamByID[grp.Target]
		if def == nil {
			return opt.None[int64](), nil
		}
		name, ok := cat.streamName(grp.Target)
		if !ok {
			return opt.None[int64](), nil
		}
		payload, ok := bytesCol(def.Schema.Columns, p.Columns, "payload")
		if !ok {
			return opt.None[int64](), nil
		}
		srcID, hasSrc := grp.Src.ID()
		dstID, hasDst := grp.Dst.ID()
		if !hasSrc || !hasDst {
			return opt.None[int64](), nil
		}
		o.outboxEmits[outboxEmitObs{
			tenant:    layout.Ref(grp.Src.TypeID(), srcID),
			dstTenant: layout.Ref(grp.Dst.TypeID(), dstID),
			stream:    name,
			payload:   payload,
		}] = true
	}
	return opt.None[int64](), nil
}

func (o *observedBackupState) ingestStreamEvent(cat *preSendCatalog, layout sqlmodel.TenantLayout, sid logentry.StreamID, raw []byte) (opt.Val[string], error) {
	ev, err := logentry.DecodeStreamEvent(raw)
	if err != nil {
		return opt.None[string](), fmt.Errorf("decode stream event on %d: %w", sid, err)
	}
	if ev.HasTick && ev.Trigger == logentry.TickManual {
		if name, ok := cat.scheduleName(ids.ObjectID(sid)); ok {
			return opt.Some(name), nil
		}
		return opt.None[string](), nil
	}
	def := cat.streamByID[ids.ObjectID(sid)]
	if def == nil || !ev.HasTenant {
		return opt.None[string](), nil
	}
	name, ok := cat.streamName(ids.ObjectID(sid))
	if !ok {
		return opt.None[string](), nil
	}
	payload, ok := bytesCol(def.Schema.Columns, ev.Payload.Bytes(), "payload")
	if !ok {
		return opt.None[string](), nil
	}
	o.streamEmits[streamEmitObs{
		tenant:  layout.Ref(ev.TenantTypeID, ev.Tenant),
		stream:  name,
		payload: payload,
	}] = true
	return opt.None[string](), nil
}

func (c *preSendCatalog) tableName(id ids.ObjectID) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(c.names)) {
		if target := c.names[name]; target.Kind == catalog.KindTable && target.ID == id {
			return name, true
		}
	}
	return "", false
}

func (c *preSendCatalog) streamName(id ids.ObjectID) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(c.names)) {
		if target := c.names[name]; target.Kind == catalog.KindStream && target.ID == id {
			return name, true
		}
	}
	return "", false
}

func (o *observedBackupState) recordEventBySeq(cat *preSendCatalog, target map[string]evBySeqRef, key, val []byte) (evBySeqRef, bool) {
	evID, tn, _, err := eventkey.DecodeEventBySeqKey(key)
	if err != nil || cat.eventByID[evID] == nil {
		return evBySeqRef{}, false
	}
	v, verr := eventkey.DecodeEventBySeqValue(val)
	if verr != nil {
		return evBySeqRef{}, false
	}
	ref := evBySeqRef{eventID: evID, tenant: tn, pos: v.Pos}
	target[string(key)] = ref
	o.work++
	return ref, true
}

func (o *observedBackupState) resolveEventEmit(cat *preSendCatalog, layout sqlmodel.TenantLayout, ref evBySeqRef, raw []byte) error {
	def := cat.eventByID[ref.eventID]
	if def == nil {
		return nil
	}
	ev, err := logentry.DecodeStreamEvent(raw)
	if err != nil {
		return fmt.Errorf("decode EVENT %d record at pos %d: %w", ref.eventID, ref.pos, err)
	}
	name, ok := cat.eventName(ref.eventID)
	if !ok {
		return nil
	}
	payload, ok := bytesCol(def.Columns, ev.Payload.Bytes(), "payload")
	if !ok {
		return nil
	}
	var tn opt.Val[string]
	if id, has := ref.tenant.ID(); has {
		tn = opt.Some(layout.Ref(ref.tenant.TypeID(), id))
	}
	o.eventEmits[eventEmitObs{tenant: tn, event: name, payload: payload}] = true
	return nil
}

func (c *preSendCatalog) eventName(id ids.ObjectID) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(c.names)) {
		if target := c.names[name]; target.Kind == catalog.KindEvent && target.ID == id {
			return name, true
		}
	}
	return "", false
}

func (c *preSendCatalog) scheduleName(id ids.ObjectID) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(c.names)) {
		if target := c.names[name]; target.Kind == catalog.KindSchedule && target.ID == id {
			return name, true
		}
	}
	return "", false
}

func colPos(cols []catalog.Column, name string) (int, bool) {
	for i, c := range cols {
		if c.Name == name {
			return i, true
		}
	}
	return 0, false
}

func int64Col(def *catalog.Table, row []history.Value, name string) (int64, bool) {
	pos, ok := colPos(def.Columns, name)
	if !ok || pos >= len(row) || row[pos].Int64 == nil {
		return 0, false
	}
	return *row[pos].Int64, true
}

func stringCol(def *catalog.Table, row []history.Value, name string) (string, bool) {
	pos, ok := colPos(def.Columns, name)
	if !ok || pos >= len(row) || row[pos].String == nil {
		return "", false
	}
	return *row[pos].String, true
}

func bytesCol(cols []catalog.Column, data []byte, name string) (string, bool) {
	pos, ok := colPos(cols, name)
	if !ok {
		return "", false
	}
	typed := make([]types.Value, len(cols))
	if err := codec.DecodeEventColumnsInto(cols, nil, data, typed); err != nil {
		return "", false
	}
	if typed[pos].IsNull() || typed[pos].Kind() != types.Bytes {
		return "", false
	}
	return typed[pos].AsBytes(), true
}

func actionTenant(a history.BackupPreSendAction) opt.Val[string] {
	return a.Match(history.BackupPreSendActionCases[opt.Val[string]]{
		TableWrite:      func(w history.BackupTableWrite) opt.Val[string] { return w.Tenant },
		StreamEmit:      func(e history.BackupStreamEmit) opt.Val[string] { return opt.Some(e.Tenant) },
		EventEmit:       func(e history.BackupEventEmit) opt.Val[string] { return opt.Some(e.Tenant) },
		SharedReadWrite: func(rw history.BackupSharedReadWrite) opt.Val[string] { return opt.Some(rw.Tenant) },
		OutboxEmit:      func(ob history.BackupOutboxEmit) opt.Val[string] { return opt.Some(ob.Tenant) },
		ScheduleTrigger: func(history.BackupScheduleTrigger) opt.Val[string] { return opt.None[string]() },
	})
}

func verifyPreSend(
	prefix history.BackupPrefix,
	cutTime opt.Val[backupfmt.UnixNanos],
	cat *preSendCatalog,
	archObs *observedBackupState,
	restObs *observedBackupState,
	findings *checkcore.Findings,
) uint64 {
	var work uint64
	cut, hasCut := cutTime.Get()
	type sharedKey struct {
		table string
		key   int64
	}
	type actionCheck struct {
		catMissing  bool
		catMsg      string
		archOK      bool
		archMsg     string
		checkRest   bool
		restOK      bool
		restMsg     string
		sharedWrite opt.Val[history.BackupTableWrite]
	}
	unended := make(map[int]bool, len(prefix.UnendedOps))
	for _, id := range prefix.UnendedOps {
		unended[id] = true
	}
	okOps := make(map[int]bool, len(prefix.Ops))
	for _, op := range prefix.Ops {
		if !unended[op.ID] && op.Ended >= 0 && op.Outcome == history.OK {
			okOps[op.ID] = true
		}
	}
	finalSharedWrite := map[sharedKey]history.BackupTableWrite{}
	unmarkedPlanned := map[string]int{}
	var records []history.BackupPreSendRecord
	for _, opID := range slices.Sorted(maps.Keys(prefix.PreSendByOp)) {
		for _, pre := range prefix.PreSendByOp[opID] {
			if hasCut && !pre.SentAt.IsZero() && backupfmt.UnixNanos(pre.SentAt.UnixNano()) > cut {
				continue
			}
			records = append(records, pre)
		}
	}
	for _, pre := range records {
		ac := pre.Action.Match(history.BackupPreSendActionCases[actionCheck]{
			TableWrite: func(w history.BackupTableWrite) actionCheck {
				if cat.tableByName[w.Table] == nil {
					return actionCheck{
						catMissing: true,
						catMsg:     fmt.Sprintf("pre-send op %d references unknown table %q", pre.Op, w.Table),
					}
				}
				want := tableWriteObs{tenant: w.Tenant, table: w.Table, key: w.Key, value: w.Value}
				var sw opt.Val[history.BackupTableWrite]
				if !w.Tenant.IsSome() {
					sw = opt.Some(w)
				}
				return actionCheck{
					archOK:      archObs.tableWrites[want],
					archMsg:     fmt.Sprintf("pre-send op %d table_write (%s key=%d value=%q) missing or mismatched in backup archive", pre.Op, w.Table, w.Key, w.Value),
					sharedWrite: sw,
				}
			},
			StreamEmit: func(e history.BackupStreamEmit) actionCheck {
				if cat.streamByName[e.Stream] == nil {
					return actionCheck{
						catMissing: true,
						catMsg:     fmt.Sprintf("pre-send op %d references unknown stream %q", pre.Op, e.Stream),
					}
				}
				want := streamEmitObs{tenant: e.Tenant, stream: e.Stream, payload: e.Payload}
				return actionCheck{
					archOK:  archObs.streamEmits[want],
					archMsg: fmt.Sprintf("pre-send op %d stream_emit (%s tenant=%s payload=%q) missing or mismatched in backup archive", pre.Op, e.Stream, e.Tenant, e.Payload),
				}
			},
			EventEmit: func(e history.BackupEventEmit) actionCheck {
				work++
				if cat.eventByName[e.Event] == nil {
					return actionCheck{
						catMissing: true,
						catMsg:     fmt.Sprintf("pre-send op %d references unknown event %q", pre.Op, e.Event),
					}
				}
				want := eventEmitObs{tenant: opt.Some(e.Tenant), event: e.Event, payload: e.Payload}
				return actionCheck{
					archOK:    archObs.eventEmits[want],
					archMsg:   fmt.Sprintf("pre-send op %d event_emit (%s tenant=%s payload=%q) missing or mismatched in backup archive", pre.Op, e.Event, e.Tenant, e.Payload),
					checkRest: restObs != nil,
					restOK:    restObs != nil && restObs.eventEmits[want],
					restMsg:   fmt.Sprintf("pre-send op %d event_emit (%s tenant=%s payload=%q) missing or mismatched in restored database", pre.Op, e.Event, e.Tenant, e.Payload),
				}
			},
			SharedReadWrite: func(rw history.BackupSharedReadWrite) actionCheck {
				if cat.tableByName[rw.Table] == nil || cat.tableByName[rw.RefTable] == nil {
					return actionCheck{
						catMissing: true,
						catMsg:     fmt.Sprintf("pre-send op %d references unknown table %q or ref_table %q", pre.Op, rw.Table, rw.RefTable),
					}
				}
				want := sharedReadWriteObs{
					tenant:   rw.Tenant,
					table:    rw.Table,
					key:      rw.Key,
					value:    rw.Value,
					refTable: rw.RefTable,
					refKey:   rw.RefKey,
				}
				return actionCheck{
					archOK:    archObs.sharedRW[want],
					archMsg:   fmt.Sprintf("pre-send op %d shared_read_write (%s key=%d value=%q ref=%s/%d) missing or mismatched in backup archive", pre.Op, rw.Table, rw.Key, rw.Value, rw.RefTable, rw.RefKey),
					checkRest: restObs != nil,
					restOK:    restObs != nil && restObs.sharedRW[want],
					restMsg:   fmt.Sprintf("pre-send op %d shared_read_write (%s key=%d value=%q ref=%s/%d) missing or mismatched in restored database", pre.Op, rw.Table, rw.Key, rw.Value, rw.RefTable, rw.RefKey),
				}
			},
			OutboxEmit: func(ob history.BackupOutboxEmit) actionCheck {
				if cat.streamByName[ob.Stream] == nil {
					return actionCheck{
						catMissing: true,
						catMsg:     fmt.Sprintf("pre-send op %d references unknown outbox stream %q", pre.Op, ob.Stream),
					}
				}
				want := outboxEmitObs{tenant: ob.Tenant, dstTenant: ob.DstTenant, stream: ob.Stream, payload: ob.Payload}
				return actionCheck{
					archOK:  archObs.outboxEmits[want],
					archMsg: fmt.Sprintf("pre-send op %d outbox_emit (%s %s->%s payload=%q) missing or mismatched in backup archive", pre.Op, ob.Stream, ob.Tenant, ob.DstTenant, ob.Payload),
				}
			},
			ScheduleTrigger: func(tr history.BackupScheduleTrigger) actionCheck {
				if cat.scheduleByName[tr.Schedule] == nil {
					return actionCheck{
						catMissing: true,
						catMsg:     fmt.Sprintf("pre-send op %d references unknown schedule %q", pre.Op, tr.Schedule),
					}
				}
				if mk, ok := pre.Marker.Get(); ok {
					return actionCheck{
						archOK:  archObs.manualTriggers[manualTriggerObs{schedule: tr.Schedule, marker: mk}],
						archMsg: fmt.Sprintf("pre-send op %d schedule_trigger (%s) missing manual tick paired with marker %d in backup archive", pre.Op, tr.Schedule, mk),
					}
				}
				unmarkedPlanned[tr.Schedule]++
				return actionCheck{
					archOK:  archObs.unmarkedTriggers[tr.Schedule] > 0,
					archMsg: fmt.Sprintf("pre-send op %d schedule_trigger (%s) missing manual tick in backup archive", pre.Op, tr.Schedule),
				}
			},
		})
		if ac.catMissing {
			findings.AddViolation("OP-2", "%s", ac.catMsg)
			continue
		}
		mk, hasMarker := pre.Marker.Get()
		markerWant := markerObs{tenant: actionTenant(pre.Action), marker: mk}
		markerInArch := hasMarker && archObs.markers[markerWant]
		markerInRest := hasMarker && restObs != nil && restObs.markers[markerWant]
		restInObs := ac.checkRest && ac.restOK
		// An op that did not end OK may have crashed before committing, so
		// leaving both marker and action data absent is valid; partial presence
		// or mismatched data is still reported as OP-2.
		if !okOps[pre.Op] && !ac.archOK && !restInObs && !markerInArch && !markerInRest {
			continue
		}
		if !ac.archOK {
			findings.AddViolation("OP-2", "%s", ac.archMsg)
		}
		if ac.checkRest && !ac.restOK {
			findings.AddViolation("OP-2", "%s", ac.restMsg)
		}
		if sw, ok := ac.sharedWrite.Get(); ok {
			finalSharedWrite[sharedKey{table: sw.Table, key: sw.Key}] = sw
		}
		if hasMarker {
			if !markerInArch {
				findings.AddViolation("OP-2", "pre-send op %d marker %d missing in backup archive", pre.Op, mk)
			}
			if restObs != nil && !markerInRest {
				findings.AddViolation("OP-2", "pre-send op %d marker %d missing in restored database", pre.Op, mk)
			}
		}
	}
	for _, sched := range slices.Sorted(maps.Keys(archObs.unmarkedTriggers)) {
		got := archObs.unmarkedTriggers[sched]
		want := unmarkedPlanned[sched]
		if got > want {
			findings.AddViolation("OP-2", "backup archive contains %d manual tick(s) for schedule %q without a marker (expected at most %d)", got, sched, want)
		}
	}
	if restObs != nil {
		for _, k := range slices.SortedFunc(maps.Keys(finalSharedWrite), func(a, b sharedKey) int {
			if a.table != b.table {
				if a.table < b.table {
					return -1
				}
				return 1
			}
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
			return 0
		}) {
			w := finalSharedWrite[k]
			want := tableWriteObs{tenant: w.Tenant, table: w.Table, key: w.Key, value: w.Value}
			if !restObs.tableWrites[want] {
				findings.AddViolation("OP-2", "final shared table_write (%s key=%d value=%q) missing or mismatched in restored database", w.Table, w.Key, w.Value)
			}
		}
	}
	return work
}
