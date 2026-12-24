package txmodel

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

var settleWritesCompleted = statements.NewTable(statements.Cases[bool]{
	Select:                 false,
	Explain:                false,
	Insert:                 false,
	Update:                 false,
	Delete:                 false,
	TruncateTable:          false,
	SetAutoIncrement:       false,
	Emit:                   false,
	Cancel:                 false,
	Ack:                    true,
	Nak:                    true,
	Defer:                  true,
	Term:                   true,
	InsertIntoDeadLetters:  false,
	RedriveFromDeadLetters: false,
	DeleteFromDeadLetters:  false,
	SeekConsumer:           false,
	TruncateStream:         false,
	TruncateQueue:          false,
	TriggerSchedule:        false,
	PurgeTenant:            false,
	FenceTenant:            false,
	UnfenceTenant:          false,
	CreateSchema:           false,
	DropSchema:             false,
	CreateType:             false,
	DropType:               false,
	CreateTable:            false,
	AlterTable:             false,
	DropTable:              false,
	CreateStream:           false,
	AlterStream:            false,
	DropStream:             false,
	CreateQueue:            false,
	AlterQueue:             false,
	DropQueue:              false,
	CreateConsumer:         false,
	AlterConsumer:          false,
	DropConsumer:           false,
	CreateSchedule:         false,
	AlterSchedule:          false,
	DropSchedule:           false,
	CreateRole:             false,
	DropRole:               false,
	Grant:                  false,
	Revoke:                 false,
	CreateToken:            false,
	AlterToken:             false,
	DropToken:              false,
	CreateTokenIssuer:      false,
	AlterTokenIssuer:       false,
	DropTokenIssuer:        false,
	StartJob:               false,
	PauseJob:               false,
	ResumeJob:              false,
	KillJob:                false,
	PauseConsumer:          false,
	ResumeConsumer:         false,
	PauseQueue:             false,
	ResumeQueue:            false,
	PauseSchedule:          false,
	ResumeSchedule:         false,
	PauseOutbox:            false,
	ResumeOutbox:           false,
	PauseBackground:        false,
	ResumeBackground:       false,
	DropOutbox:             false,
	KillQuery:              false,
	KillWatch:              false,
	AlterCluster:           false,
	Begin:                  false,
	Commit:                 false,
	Rollback:               false,
	ExtendOn:               false,
})

// completedExpect tracks the completed_event (0x26) point keys and delete
// ranges authorized by the statements executed in a single BatchRun.
//
//exhaustruct:enforce
type completedExpect struct {
	// ranges holds exact completed_event (0x26) delete ranges authorized by
	// DROP, TRUNCATE, and PURGE TENANT statements of the batch.
	ranges map[RangeKey]bool
	// upkeep maps object IDs cleared by TRUNCATE or PURGE TENANT to the tenant
	// buckets whose 0x00/0x10/0x11 upkeep mutations are authorized.
	upkeep map[catalog.ObjectID]map[uint16]bool
	// settled maps object IDs of Consumers, Queues, and Schedules targeted by
	// ACK, NAK, DEFER, or TERM in this batch to the tenant refs settled.
	settled map[catalog.ObjectID]map[string]bool
}

func newCompletedExpect() completedExpect {
	return completedExpect{
		ranges:  map[RangeKey]bool{},
		upkeep:  map[catalog.ObjectID]map[uint16]bool{},
		settled: map[catalog.ObjectID]map[string]bool{},
	}
}

// RecordSettlements authorizes completed_event (0x26) point mutations for the
// structured ACK/NAK/DEFER/TERM settlements carried by an ExecuteTx request.
func RecordSettlements(b *BatchRun, settlements []history.Settlement) {
	for _, s := range settlements {
		switch s.Action {
		case history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm:
		default:
			continue
		}
		id, ok := settleTargetIDInBatch(b, s.Target)
		if !ok {
			continue
		}
		tn := s.Tenant
		if tn == "" {
			tn = b.tenant
		}
		b.completed.addSettled(id, tn)
	}
}

func (e *completedExpect) addSettled(id catalog.ObjectID, tenant string) {
	tenants := e.settled[id]
	if tenants == nil {
		tenants = map[string]bool{}
		e.settled[id] = tenants
	}
	tenants[tenant] = true
}

func (e *completedExpect) hasRange(rk RangeKey) bool {
	return e.ranges[rk]
}

// checkMutation reports whether a point put or delete on a completed_event
// (0x26) key is authorized by b's settlement or tenant-clear statements.
func (e *completedExpect) checkMutation(b *BatchRun, key []byte, isPut bool) bool {
	info, ok := checkcore.DecodeCompletedKey(key)
	if !ok {
		return false
	}
	objID := catalog.ObjectID(info.ObjectID)
	if tenants, ok := e.settled[objID]; ok {
		if isPut && (info.Kind == checkcore.CompletedKeyRecord || info.Kind == checkcore.CompletedKeyByTime) {
			if !info.Tenant.HasTenant() {
				return tenants[""]
			}
			if b.model == nil {
				return false
			}
			for _, tn := range slices.Sorted(maps.Keys(tenants)) {
				if tn != "" && info.Tenant == b.model.layout.Keyspace(tn) {
					return true
				}
			}
			return false
		}
		return true
	}
	buckets, ok := e.upkeep[objID]
	if !ok {
		return false
	}
	switch info.Kind {
	case checkcore.CompletedKeyShardCounts:
		return true
	case checkcore.CompletedKeyBucketAge, checkcore.CompletedKeyBucketByID:
		return buckets[info.Bucket]
	case checkcore.CompletedKeyCounts, checkcore.CompletedKeyRecord, checkcore.CompletedKeyByTime:
		return false
	default:
		return false
	}
}

func (e *completedExpect) allowGroupRange(id catalog.ObjectID) {
	sp := consumerkey.CompletedEventGroupSpan(ids.ObjectID(id))
	e.ranges[RangeKey{Lower: string(sp.Start), Upper: string(sp.End)}] = true
}

func (e *completedExpect) allowTenantClear(id catalog.ObjectID, tn keyspace.Tenant) error {
	sp, err := consumerkey.CompletedEventSpan(ids.ObjectID(id), tn.Scope())
	if err != nil {
		return err
	}
	e.ranges[RangeKey{Lower: string(sp.Start), Upper: string(sp.End)}] = true
	if tn.HasTenant() {
		buckets := e.upkeep[id]
		if buckets == nil {
			buckets = map[uint16]bool{}
			e.upkeep[id] = buckets
		}
		buckets[tn.Bucket()] = true
	}
	return nil
}

func (e *completedExpect) allowTruncateStream(b *BatchRun, name string) error {
	sid, ok := b.stream(name)
	if !ok {
		return nil
	}
	sd, hasDef := streamDefInBatch(b, sid)
	if !hasDef {
		return nil
	}
	tn, okTn := truncateTenantOf(b, sd.Schema)
	if !okTn {
		return nil
	}
	for _, cid := range streamConsumersInBatch(b, sid) {
		if err := e.allowTenantClear(cid, tn); err != nil {
			return err
		}
	}
	return nil
}

func (e *completedExpect) allowTruncateQueue(b *BatchRun, name string) error {
	qid, ok := queueByNameInBatch(b, name)
	if !ok {
		return nil
	}
	qd, hasDef := queueDefInBatch(b, qid)
	if !hasDef {
		return nil
	}
	tn, okTn := truncateTenantOf(b, qd.Schema)
	if !okTn {
		return nil
	}
	return e.allowTenantClear(qid, tn)
}

func (e *completedExpect) allowPurge(b *BatchRun, tn string) error {
	kt := b.model.layout.Keyspace(tn)
	typeID := b.model.layout.TypeOf(tn)
	seen := map[catalog.ObjectID]bool{}
	allow := func(id catalog.ObjectID) error {
		if seen[id] {
			return nil
		}
		seen[id] = true
		return e.allowTenantClear(id, kt)
	}
	for _, id := range slices.Sorted(maps.Keys(b.model.queues)) {
		if q := b.model.queues[id]; q != nil && q.Schema.HasTenant() && q.Schema.TenantTypeID() == typeID {
			if err := allow(id); err != nil {
				return err
			}
		}
	}
	if b.ch != nil {
		for _, id := range slices.Sorted(maps.Keys(b.ch.Queues)) {
			if q := b.ch.Queues[id]; q != nil && q.Schema.HasTenant() && q.Schema.TenantTypeID() == typeID {
				if err := allow(id); err != nil {
					return err
				}
			}
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(b.model.streamDefs)) {
		if sd := b.model.streamDefs[sid]; sd != nil && sd.Schema.HasTenant() && sd.Schema.TenantTypeID() == typeID {
			for _, cid := range streamConsumersInBatch(b, sid) {
				if err := allow(cid); err != nil {
					return err
				}
			}
		}
	}
	if b.ch != nil {
		for _, sid := range slices.Sorted(maps.Keys(b.ch.Streams)) {
			if sd := b.ch.Streams[sid]; sd != nil && sd.Schema.HasTenant() && sd.Schema.TenantTypeID() == typeID {
				for _, cid := range streamConsumersInBatch(b, sid) {
					if err := allow(cid); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func (e *completedExpect) recordSettle(b *BatchRun, s *syntax.Settle) {
	if !settleWritesCompleted.Get(s.Action) || s.Target == nil {
		return
	}
	if id, ok := settleTargetIDInBatch(b, s.Target.Name.Name); ok {
		e.addSettled(id, b.tenant)
	}
}

func truncateTenantOf(b *BatchRun, schema catalog.EventSchema) (keyspace.Tenant, bool) {
	if !schema.HasTenant() {
		return keyspace.NoTenant(), true
	}
	if b.tenant == "" {
		return keyspace.Tenant{}, false
	}
	return b.model.layout.Keyspace(b.tenant), true
}

func streamDefInBatch(b *BatchRun, id catalog.ObjectID) (*catalog.Stream, bool) {
	if b.ch != nil {
		if s := b.ch.Streams[id]; s != nil {
			return s, true
		}
	}
	s := b.model.streamDefs[id]
	return s, s != nil
}

func queueDefInBatch(b *BatchRun, id catalog.ObjectID) (*catalog.Queue, bool) {
	if b.ch != nil {
		if q := b.ch.Queues[id]; q != nil {
			return q, true
		}
	}
	q := b.model.queues[id]
	return q, q != nil
}

func queueByNameInBatch(b *BatchRun, name string) (catalog.ObjectID, bool) {
	if b.ddl.StreamDropped(name) {
		return 0, false
	}
	if b.ch != nil {
		if id, ok := b.ch.StreamNames[name]; ok {
			if _, isQ := queueDefInBatch(b, id); isQ {
				return id, true
			}
		}
	}
	if id, ok := b.model.streams[name]; ok {
		if _, isQ := queueDefInBatch(b, id); isQ {
			return id, true
		}
	}
	return 0, false
}

func consumerByNameInBatch(b *BatchRun, name string) (catalog.ObjectID, bool) {
	if b.ch != nil {
		if id, ok := b.ch.ConsumerNames[name]; ok {
			return id, true
		}
	}
	id, ok := b.model.consumers[name]
	return id, ok
}

func streamConsumersInBatch(b *BatchRun, sid catalog.ObjectID) []catalog.ObjectID {
	var out []catalog.ObjectID
	if sd := b.model.streamDefs[sid]; sd != nil {
		for _, a := range sd.Consumers {
			out = append(out, a.ID)
		}
	}
	if b.ch != nil {
		if sd := b.ch.Streams[sid]; sd != nil {
			for _, a := range sd.Consumers {
				out = append(out, a.ID)
			}
		}
		for _, cid := range slices.Sorted(maps.Keys(b.ch.Consumers)) {
			if c := b.ch.Consumers[cid]; c != nil && c.Stream == sid {
				out = append(out, cid)
			}
		}
	}
	for _, cid := range slices.Sorted(maps.Keys(b.model.consumerDefs)) {
		if c := b.model.consumerDefs[cid]; c != nil && c.Stream == sid {
			out = append(out, cid)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func settleTargetIDInBatch(b *BatchRun, name string) (catalog.ObjectID, bool) {
	if id, ok := consumerByNameInBatch(b, name); ok {
		return id, true
	}
	if id, ok := queueByNameInBatch(b, name); ok {
		return id, true
	}
	if b.ch != nil {
		if id, ok := b.ch.ScheduleNames[name]; ok {
			return id, true
		}
	}
	id, ok := b.model.schedules[name]
	return id, ok
}
