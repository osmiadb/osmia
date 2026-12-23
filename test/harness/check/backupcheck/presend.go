package backupcheck

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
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
	if in.Findings == nil {
		return errors.New("backupcheck: Findings is nil")
	}
	v := newPreSendVerifier(in.Layout, in.CutTime)
	catErr, obsErr := v.ingestArchive(nil, nil, in.Entries)
	if catErr != nil {
		return fmt.Errorf("backupcheck: %w", catErr)
	}
	if obsErr != nil {
		in.Findings.AddViolation("OP-2", "%v", obsErr)
		return nil
	}
	for _, m := range in.Restored {
		if err := v.ingestRestored(m); err != nil {
			in.Findings.AddViolation("OP-2", "decode restored state machine for pre-send check: %v", err)
			return nil
		}
	}
	v.verify(in.Prefix, in.Findings)
	return nil
}

type preSendVerifier struct {
	layout  sqlmodel.TenantLayout
	cutTime opt.Val[backupfmt.UnixNanos]
	cat     *preSendCatalog
	archObs *observedBackupState
	restObs *observedBackupState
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
		if err := v.archObs.ingestMutations(v.cat, v.layout, pe.Entry.Mutations); err != nil {
			return nil, fmt.Errorf("decode committed entry on shard %q LSN %d for pre-send check: %w", pe.Shard, pe.Entry.LSN, err)
		}
	}
	return nil, nil
}

func (v *preSendVerifier) ingestRestored(m *statemachine.Machine) error {
	if v.restObs == nil {
		v.restObs = newObservedBackupState()
	}
	return v.restObs.ingestMachine(v.cat, v.layout, m)
}

func (v *preSendVerifier) verify(prefix history.BackupPrefix, findings *checkcore.Findings) {
	verifyPreSend(prefix, v.cutTime, v.cat, v.archObs, v.restObs, findings)
}

type preSendCatalog struct {
	names          map[string]catalog.NameTarget
	tableByID      map[ids.ObjectID]*catalog.Table
	streamByID     map[ids.ObjectID]*catalog.Stream
	scheduleByID   map[ids.ObjectID]*catalog.Schedule
	tableByName    map[string]*catalog.Table
	streamByName   map[string]*catalog.Stream
	scheduleByName map[string]*catalog.Schedule
}

func newPreSendCatalog() *preSendCatalog {
	return &preSendCatalog{
		names:          map[string]catalog.NameTarget{},
		tableByID:      map[ids.ObjectID]*catalog.Table{},
		streamByID:     map[ids.ObjectID]*catalog.Stream{},
		scheduleByID:   map[ids.ObjectID]*catalog.Schedule{},
		tableByName:    map[string]*catalog.Table{},
		streamByName:   map[string]*catalog.Stream{},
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
		case *catalog.Schedule:
			c.scheduleByID[id] = d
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

type observedBackupState struct {
	tableWrites    map[tableWriteObs]bool
	sharedRW       map[sharedReadWriteObs]bool
	streamEmits    map[streamEmitObs]bool
	outboxEmits    map[outboxEmitObs]bool
	manualTriggers map[string]bool
	markers        map[markerObs]bool
}

func newObservedBackupState() *observedBackupState {
	return &observedBackupState{
		tableWrites:    map[tableWriteObs]bool{},
		sharedRW:       map[sharedReadWriteObs]bool{},
		streamEmits:    map[streamEmitObs]bool{},
		outboxEmits:    map[outboxEmitObs]bool{},
		manualTriggers: map[string]bool{},
		markers:        map[markerObs]bool{},
	}
}

func (o *observedBackupState) ingestMutations(cat *preSendCatalog, layout sqlmodel.TenantLayout, muts []logentry.Mutation) error {
	for _, mut := range muts {
		switch m := mut.(type) {
		case logentry.TablePut:
			if err := o.ingestKV(cat, layout, m.Key, m.Value); err != nil {
				return err
			}
		case logentry.StreamAppend:
			for _, raw := range m.Events {
				if err := o.ingestStreamEvent(cat, layout, m.Stream, raw); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (o *observedBackupState) ingestMachine(cat *preSendCatalog, layout sqlmodel.TenantLayout, m *statemachine.Machine) error {
	tables, streams := m.Layers()
	if err := tables.Scan(nil, nil, func(k, v []byte) error {
		return o.ingestKV(cat, layout, k, v)
	}); err != nil {
		return err
	}
	if streams == nil {
		return nil
	}
	for _, sid := range streams.Streams() {
		if err := streams.Scan(sid, func(_ logentry.StreamPos, raw []byte) error {
			return o.ingestStreamEvent(cat, layout, sid, raw)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (o *observedBackupState) ingestKV(cat *preSendCatalog, layout sqlmodel.TenantLayout, key, val []byte) error {
	switch {
	case bytes.HasPrefix(key, keys.TableRow.Tag()):
		tid, err := checkcore.RowTable(key)
		if err != nil {
			return nil
		}
		def := cat.tableByID[tid]
		if def == nil {
			return nil
		}
		name, ok := cat.tableName(tid)
		if !ok {
			return nil
		}
		_, row, _, err := checkcore.DecodeRowValues(def, key, val)
		if err != nil {
			return fmt.Errorf("decode row of table %s: %w", name, err)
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
			}
			return nil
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
			return fmt.Errorf("decode outbox_payload key: %w", err)
		}
		p, err := outboxkey.DecodeOutboxPayload(val)
		if err != nil {
			return fmt.Errorf("decode outbox_payload value: %w", err)
		}
		def := cat.streamByID[grp.Target]
		if def == nil {
			return nil
		}
		name, ok := cat.streamName(grp.Target)
		if !ok {
			return nil
		}
		payload, ok := bytesCol(def.Schema.Columns, p.Columns, "payload")
		if !ok {
			return nil
		}
		srcID, hasSrc := grp.Src.ID()
		dstID, hasDst := grp.Dst.ID()
		if !hasSrc || !hasDst {
			return nil
		}
		o.outboxEmits[outboxEmitObs{
			tenant:    layout.Ref(grp.Src.TypeID(), srcID),
			dstTenant: layout.Ref(grp.Dst.TypeID(), dstID),
			stream:    name,
			payload:   payload,
		}] = true
	}
	return nil
}

func (o *observedBackupState) ingestStreamEvent(cat *preSendCatalog, layout sqlmodel.TenantLayout, sid logentry.StreamID, raw []byte) error {
	ev, err := logentry.DecodeStreamEvent(raw)
	if err != nil {
		return fmt.Errorf("decode stream event on %d: %w", sid, err)
	}
	if ev.HasTick && ev.Trigger == logentry.TickManual {
		if name, ok := cat.scheduleName(ids.ObjectID(sid)); ok {
			o.manualTriggers[name] = true
		}
		return nil
	}
	def := cat.streamByID[ids.ObjectID(sid)]
	if def == nil || !ev.HasTenant {
		return nil
	}
	name, ok := cat.streamName(ids.ObjectID(sid))
	if !ok {
		return nil
	}
	payload, ok := bytesCol(def.Schema.Columns, ev.Payload.Bytes(), "payload")
	if !ok {
		return nil
	}
	o.streamEmits[streamEmitObs{
		tenant:  layout.Ref(ev.TenantTypeID, ev.Tenant),
		stream:  name,
		payload: payload,
	}] = true
	return nil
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
) {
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
				return actionCheck{
					archOK:  archObs.manualTriggers[tr.Schedule],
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
}
