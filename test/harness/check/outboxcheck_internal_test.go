package check

import (
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The tenants and the targets of the histories of the outbox: the sender a
// on shard_1, the receiver b on shard_2, and the Global Shard, which sends
// and receives as no tenant.
var (
	obA = keyspace.ForTenant(1, "a")
	obB = keyspace.ForTenant(2, "b")
	obG = keyspace.NoTenant()
)

const (
	obShardA = "shard_1"
	obShardB = "shard_2"
	// obStart is the commit time of the first entry, early in an hour.
	obStart = 400_000*outboxkey.MicrosPerHour + 1_000
)

// obEvent is an event that a history of the outbox emitted.
type obEvent struct {
	id       [16]byte
	g        outboxkey.OutboxGroup
	pos      outboxkey.OutboxPos
	shard    string
	at       int64
	causedBy [][16]byte
	// storedAt is the commit time of its last store.
	storedAt int64
}

// obHistory writes the committed entries of a run of the outbox, and
// applies each to an outboxChecker through the decoding of the entries of
// the checks of the transactions.
type obHistory struct {
	t       *testing.T
	model   *txModel
	c       *outboxChecker
	lsn     logentry.LSN
	at      int64
	local   map[string]uint64
	idList  uint64
	seq     uint64
	defect  string
	retired map[string][]uint64
	emitted map[keyspace.Tenant][]uint64
	groups  map[outboxkey.OutboxGroup]int64
}

func newObHistory(t *testing.T, defect string) *obHistory {
	return &obHistory{
		t: t, model: newTxModel(), c: newOutboxChecker(nil, 0), at: obStart, local: map[string]uint64{}, defect: defect,
		retired: map[string][]uint64{}, emitted: map[keyspace.Tenant][]uint64{}, groups: map[outboxkey.OutboxGroup]int64{},
	}
}

// commit commits muts on shard at the next time, with the purges purges.
func (h *obHistory) commit(shard string, muts []logentry.Mutation, purges ...outboxPurge) {
	h.commitAt(shard, h.at+1, muts, purges...)
}

// commitAt commits muts on shard at the time at.
func (h *obHistory) commitAt(shard string, at int64, muts []logentry.Mutation, purges ...outboxPurge) {
	h.t.Helper()
	h.lsn++
	h.at = max(h.at, at)
	h.local[shard]++
	ch, err := h.model.decode(logentry.Entry{Mutations: muts})
	if err != nil {
		h.t.Fatalf("decode the entry %d: %v", h.lsn, err)
	}
	if err := h.c.apply(outboxEntryOf(h.lsn, ids.ShardID(shard), ids.EpochMicros(at), ch, purges)); err != nil {
		h.t.Fatalf("apply the entry %d: %v", h.lsn, err)
	}
}

func (h *obHistory) must(key []byte, err error) []byte {
	h.t.Helper()
	if err != nil {
		h.t.Fatal(err)
	}
	return key
}

// hour returns the hour of the next commit.
func (h *obHistory) hour() uint64 { return uint64(h.at+1) / outboxkey.MicrosPerHour }

// emit commits n events of the group g on shard at the next time, which
// settled causedBy.
func (h *obHistory) emit(shard string, g outboxkey.OutboxGroup, n uint32) []*obEvent {
	return h.emitAt(shard, h.at+1, g, n)
}

// emitAt commits n events of the group g on shard at the time at.
func (h *obHistory) emitAt(shard string, at int64, g outboxkey.OutboxGroup, n uint32) []*obEvent {
	h.t.Helper()
	evs, muts := h.emitMuts(shard, at, g, n)
	h.commitAt(shard, at, muts)
	return evs
}

// emitMuts returns n events of the group g that the next entry on shard
// emits at the time at, and their writes.
func (h *obHistory) emitMuts(shard string, at int64, g outboxkey.OutboxGroup, n uint32) ([]*obEvent, []logentry.Mutation) {
	h.t.Helper()
	hour, local := uint64(at)/outboxkey.MicrosPerHour, h.local[shard]+1
	var (
		evs  []*obEvent
		muts []logentry.Mutation
	)
	for ord := range n {
		h.idList++
		ev := &obEvent{g: g, pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: local, EmitOrdinal: ord}, shard: shard, at: at, causedBy: [][16]byte{{0xca, byte(h.idList)}}}
		binary.BigEndian.PutUint64(ev.id[8:], h.idList)
		emittedAt := at
		if h.defect == "emittedAt" {
			emittedAt--
		}
		payload, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{EventID: ev.id, EmittedAtMicros: ids.EpochMicros(emittedAt), CatalogVersion: 1, OriginShardID: ids.ShardID(shard), Columns: []byte{1}, CausedBy: ev.causedBy})
		if err != nil {
			h.t.Fatal(err)
		}
		muts = append(muts,
			logentry.TablePut{Key: h.must(outboxkey.OutboxEntryKey(g, ev.pos)), Value: outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{EmitHour: hour, EmittedAtMicros: ids.EpochMicros(at), EventID: ev.id, RetainedSize: 10})},
			logentry.TablePut{Key: h.must(outboxkey.OutboxPayloadKey(hour, g, ev.pos)), Value: payload},
		)
		evs = append(evs, ev)
	}
	if _, ok := h.groups[g]; !ok {
		h.groups[g] = at
		muts = append(muts, logentry.TablePut{Key: h.must(outboxkey.OutboxGroupAgeKey(ids.EpochMicros(at), g))})
	}
	h.emitted[g.Src] = append(h.emitted[g.Src], hour)
	return evs, muts
}

// deliver commits the stores of evs on shard at the next time.
func (h *obHistory) deliver(shard string, evs ...*obEvent) { h.deliverAt(shard, h.at+1, evs...) }

// deliverAt commits the stores of evs on shard at the time at.
func (h *obHistory) deliverAt(shard string, at int64, evs ...*obEvent) {
	h.t.Helper()
	var muts []logentry.Mutation
	for _, ev := range evs {
		muts = append(muts,
			h.appendMut(at, ev),
			logentry.TablePut{Key: h.must(outboxkey.InboxDedupEventKey(ev.g.Dst, ev.id)), Value: outboxkey.EncodeDedupCommittedAt(ids.EpochMicros(at))},
		)
		ev.storedAt = at
	}
	h.commitAt(shard, at, muts)
}

// appendMut returns the append of ev to its target by an entry at the time
// at.
func (h *obHistory) appendMut(at int64, ev *obEvent) logentry.StreamAppend {
	h.t.Helper()
	h.seq++
	se := logentry.StreamEvent{EventID: ev.id, Seq: h.seq, EmittedAt: ev.at, VisibleAt: at, CausedBy: ev.causedBy, Payload: []byte{1}}
	if h.defect == "causedBy" {
		se.CausedBy = nil
	}
	if id, ok := ev.g.Dst.ID(); ok {
		se.HasTenant, se.TenantTypeID, se.Tenant = true, uint64(ev.g.Dst.TypeID()), id
	}
	data, err := logentry.EncodeStreamEvent(se)
	if err != nil {
		h.t.Fatal(err)
	}
	return logentry.StreamAppend{Stream: logentry.StreamID(ev.g.Target), Position: h.seq, Events: [][]byte{data}}
}

// ack commits on shard the removal of evs after the stores of the events
// stored, which the receiver dst stored.
func (h *obHistory) ack(shard string, dst keyspace.Tenant, stored []*obEvent, notStored ...*obEvent) {
	h.ackAt(shard, h.at+1, dst, stored, notStored...)
}

func (h *obHistory) ackAt(shard string, at int64, dst keyspace.Tenant, stored []*obEvent, notStored ...*obEvent) {
	h.t.Helper()
	var (
		muts   []logentry.Mutation
		idList [][16]byte
	)
	for _, ev := range slices.Concat(stored, notStored) {
		muts = append(muts, logentry.TableDelete{Key: h.must(outboxkey.OutboxEntryKey(ev.g, ev.pos))})
	}
	for _, ev := range stored {
		idList = append(idList, ev.id)
	}
	if len(idList) > 0 {
		v, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{AckTimeMicros: ids.EpochMicros(at), EventIDs: idList})
		if err != nil {
			h.t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: h.must(outboxkey.OutboxPendingRetireKey(dst, h.local[shard]+1)), Value: v})
	}
	h.commitAt(shard, at, muts)
}

// discard commits on shard the removal of evs with no store.
func (h *obHistory) discard(shard string, evs ...*obEvent) { h.ack(shard, obG, nil, evs...) }

// retire commits on shard the retirement of the records of the stores of
// evs by dst.
func (h *obHistory) retire(shard string, dst keyspace.Tenant, evs ...*obEvent) {
	h.t.Helper()
	hour := h.hour()
	var muts []logentry.Mutation
	for _, ev := range evs {
		muts = append(muts,
			logentry.TableDelete{Key: h.must(outboxkey.InboxDedupEventKey(dst, ev.id))},
			logentry.TablePut{Key: h.must(outboxkey.RetiredDedupKey(hour, dst, ev.id)), Value: outboxkey.EncodeDedupCommittedAt(ids.EpochMicros(ev.storedAt))},
		)
	}
	h.retired[shard] = append(h.retired[shard], hour)
	h.commit(shard, muts)
}

// sweep commits on shard the deletion of the payloads of the hour hour.
func (h *obHistory) sweep(shard string, hour uint64) {
	span := outboxkey.OutboxPayloadGroupSpan(hour)
	h.commit(shard, []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}})
}

// sweepRetired commits on shard the deletion of the retired records of each
// hour that it retired in.
func (h *obHistory) sweepRetired(shard string) {
	var muts []logentry.Mutation
	for _, hour := range slices.Compact(slices.Sorted(slices.Values(h.retired[shard]))) {
		span := outboxkey.RetiredDedupGroupSpan(hour)
		muts = append(muts, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	}
	h.commit(shard, muts)
}

// purge commits on shard the PURGE TENANT of tenant, with FORCE when force
// is true. omit leaves out the ranges of the outbox, or the range of the
// payloads of the last hour of the tenant.
func (h *obHistory) purge(shard string, tenant keyspace.Tenant, force bool, omit string) {
	h.t.Helper()
	h.commit(shard, h.purgeMuts(shard, tenant, omit), outboxPurge{tenant: tenant, force: force})
}

// purgeMuts returns the deletions of a PURGE TENANT of tenant on shard, as
// purge does.
func (h *obHistory) purgeMuts(shard string, tenant keyspace.Tenant, omit string) []logentry.Mutation {
	h.t.Helper()
	var muts []logentry.Mutation
	ranges := []func() (keyspace.Span, error){
		func() (keyspace.Span, error) { return outboxkey.OutboxSenderMetaSpan(tenant.Scope()) },
		func() (keyspace.Span, error) { return outboxkey.InboxDedupSpan(tenant.Scope()) },
	}
	hours := slices.Compact(slices.Sorted(slices.Values(h.emitted[tenant])))
	if omit == "lastHour" {
		hours = hours[:len(hours)-1]
	}
	for _, hour := range hours {
		ranges = append(ranges, func() (keyspace.Span, error) { return outboxkey.OutboxPayloadSpan(hour, tenant.Scope()) })
	}
	for _, hour := range slices.Compact(slices.Sorted(slices.Values(h.retired[shard]))) {
		ranges = append(ranges, func() (keyspace.Span, error) { return outboxkey.RetiredDedupSpan(hour, tenant.Scope()) })
	}
	if omit != "all" {
		for _, r := range ranges {
			span, err := r()
			if err != nil {
				h.t.Fatal(err)
			}
			muts = append(muts, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		}
		for g, at := range h.groups {
			if g.Src == tenant {
				muts = append(muts, logentry.TableDelete{Key: h.must(outboxkey.OutboxGroupAgeKey(ids.EpochMicros(at), g))})
				delete(h.groups, g)
			}
		}
	}
	return muts
}

// fence commits on shard a fence of tenant, or its removal, at the next
// time.
func (h *obHistory) fence(shard string, tenant keyspace.Tenant, fenced bool) {
	h.fenceAt(shard, h.at+1, tenant, fenced)
}

// fenceAt commits on shard a fence of tenant, or its removal, at the time
// at.
func (h *obHistory) fenceAt(shard string, at int64, tenant keyspace.Tenant, fenced bool) {
	key := h.must(keyspace.TenantFenceKey(tenant))
	if !fenced {
		h.commitAt(shard, at, []logentry.Mutation{logentry.TableDelete{Key: key}})
		return
	}
	h.commitAt(shard, at, []logentry.Mutation{logentry.TablePut{Key: key, Value: keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{1}, FencedAtMicros: ids.EpochMicros(at)})}})
}

// pause commits on Meta the state of the outbox paused.
func (h *obHistory) pause(paused bool) {
	h.t.Helper()
	v, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: paused})
	if err != nil {
		h.t.Fatal(err)
	}
	h.commit(string(shardmap.MetaID), []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: v}})
}

// outboxHistory writes a run of the outbox on three Data Shards that keeps
// the rules of the checks, with defect, and returns the violations that the
// checks find. The run emits events from a to b and to the Global Shard and
// from the Global Shard to b, pauses the outbox, fences b and a, purges b
// between two stores of one event, discards events with DROP OUTBOX, after
// the drop of their target, and after a cutoff of DROP OUTBOX TO, retires
// the records of the stores, sweeps the hours, and purges a with FORCE.
func outboxHistory(t *testing.T, defect string) []history.Violation {
	h := newObHistory(t, defect)
	gAB := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	gAG := outboxkey.OutboxGroup{Src: obA, Dst: obG, Target: 200}
	gGB := outboxkey.OutboxGroup{Src: obG, Dst: obB, Target: 100}
	first := h.emit(obShardA, gAB, 3)
	e1, e2, e3 := first[0], first[1], first[2]
	if defect == "payloadEarly" {
		h.sweep(obShardA, h.hour())
	}
	eg := h.emit(obShardA, gAG, 1)[0]
	eG := h.emit(string(shardmap.GlobalID), gGB, 1)[0]

	h.pause(true)
	e4 := h.emit(obShardA, gAB, 1)[0]
	if defect == "paused" {
		h.deliver(obShardB, e4)
	}
	h.pause(false)

	switch defect {
	case "order":
		h.deliver(obShardB, e2)
		h.deliver(obShardB, e1)
	case "early":
		h.deliver(obShardB, e1, e2)
		h.deliverAt(obShardB, e3.at, e3)
	default:
		h.deliver(obShardB, e1, e2)
	}
	if defect == "rolledBack" {
		ghost := &obEvent{g: gAB, at: h.at, id: [16]byte{0xee}}
		h.deliver(obShardB, ghost)
	}
	if defect != "lost" && defect != "ackUnstored" && defect != "early" {
		h.deliver(obShardB, e3)
	}
	if defect == "duplicate" {
		h.deliver(obShardB, e1)
	}
	h.deliver(string(shardmap.GlobalID), eg)
	h.deliver(obShardB, eG)
	if defect != "paused" {
		h.deliver(obShardB, e4)
	}

	h.fence(obShardB, obB, true)
	e5 := h.emit(obShardA, gAB, 1)[0]
	if defect == "fencedDst" {
		h.deliver(obShardB, e5)
	}
	h.fence(obShardB, obB, false)
	if defect != "fencedDst" {
		h.deliver(obShardB, e5)
	}

	if defect == "retireEarly" {
		h.retire(obShardB, obB, e1)
	}
	switch defect {
	case "lost":
		h.ack(obShardA, obB, []*obEvent{e1, e2, e4, e5})
		h.discard(obShardA, e3)
	case "ackUnstored":
		h.ack(obShardA, obB, []*obEvent{e1, e2, e3, e4, e5})
	case "ackEarly":
		h.ackAt(obShardA, e5.storedAt, obB, []*obEvent{e1, e2, e3, e4, e5})
	default:
		h.ack(obShardA, obB, []*obEvent{e1, e2, e3, e4, e5})
	}
	h.ack(obShardA, obG, []*obEvent{eg})
	h.ack(string(shardmap.GlobalID), obB, []*obEvent{eG})
	switch defect {
	case "retireEarly":
		h.retire(obShardB, obB, e2, e3, e4, e5, eG)
	case "inboxLost":
		k := h.must(outboxkey.InboxDedupEventKey(obB, e1.id))
		h.commit(obShardB, []logentry.Mutation{logentry.TableDelete{Key: k}})
		h.retire(obShardB, obB, e2, e3, e4, e5, eG)
	default:
		h.retire(obShardB, obB, e1, e2, e3, e4, e5, eG)
	}
	h.retire(string(shardmap.GlobalID), obG, eg)
	if defect == "retiredEarlyDelete" {
		h.sweepRetired(obShardB)
	}

	// b is purged between two stores of e6, which it stores again.
	e6 := h.emit(obShardA, gAB, 1)[0]
	h.deliver(obShardB, e6)
	h.purge(obShardB, obB, true, "")
	h.deliver(obShardB, e6)
	h.ack(obShardA, obB, []*obEvent{e6})

	// a is fenced from the emit of e7 by the holder of its fence.
	h.fence(obShardA, obA, true)
	e7 := h.emit(obShardA, gAB, 1)[0]
	if defect == "fencedSrc" {
		h.deliver(obShardB, e7)
	}
	h.fence(obShardA, obA, false)
	if defect != "fencedSrc" {
		h.deliver(obShardB, e7)
	}
	h.ack(obShardA, obB, []*obEvent{e7})

	// DROP OUTBOX FROM a ON the target of gAG discards e8.
	e8 := h.emit(obShardA, gAG, 1)[0]
	h.c.drops = append(h.c.drops, outboxDrop{tenant: obA, target: gAG.Target, start: h.at + 1, end: h.at + 1})
	h.discard(obShardA, e8)
	if defect == "lostAfterDrop" {
		h.discard(obShardA, h.emit(obShardA, gAG, 1)[0])
	}
	// The target of e9 is dropped.
	e9 := h.emit(obShardA, outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 300}, 1)[0]
	h.commit(string(shardmap.MetaID), []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(300)}})
	h.discard(obShardA, e9)
	// A cutoff of DROP OUTBOX TO b drops e10, which the ack removes as not
	// stored.
	e10 := h.emit(obShardA, gAB, 1)[0]
	cutoff := h.must(outboxkey.InboxDedupCutoffKey(obB, 0, obShardA))
	h.commit(obShardB, []logentry.Mutation{logentry.TablePut{Key: cutoff, Value: outboxkey.EncodeOutboxCutoff(outboxkey.OutboxCutoff{Epoch: 1, LSN: e10.pos.SourceLSN})}})
	h.ack(obShardA, obB, nil, e10)

	h.at += 4 * outboxkey.MicrosPerHour
	h.sweep(obShardA, uint64(obStart)/outboxkey.MicrosPerHour)
	if defect != "sweepOmitted" {
		h.sweep(string(shardmap.GlobalID), uint64(obStart)/outboxkey.MicrosPerHour)
	}
	h.sweepRetired(obShardB)
	if defect != "retiredSweepOmitted" {
		h.sweepRetired(string(shardmap.GlobalID))
	}

	e11 := h.emit(obShardA, gAB, 1)[0]
	switch defect {
	case "purgeNoRanges":
		h.purge(obShardA, obA, true, "all")
	case "purgeLeftover":
		h.purge(obShardA, obA, true, "lastHour")
	case "unforcedPurge":
		h.purge(obShardA, obA, false, "")
	default:
		h.purge(obShardA, obA, true, "")
	}
	if defect == "postPurgeDelivery" {
		h.deliver(obShardB, e11)
	}
	h.c.settled = h.at + 1
	return h.c.finish()
}

// A run of the outbox that keeps the rules of the checks has no violation:
// its stores, acks, retirements, sweeps, pauses, fences, purges, and
// discards are each allowed, and b stores e6 again after its purge.
func TestTheChecksOfTheOutboxFindNoViolationInARunThatKeepsTheirRules(t *testing.T) {
	if vs := outboxHistory(t, ""); len(vs) > 0 {
		t.Fatalf("the checks of the outbox found violations in a run that keeps their rules: %v", vs)
	}
}

// Each defect of a run of the outbox breaks a rule of the checks, and they
// report it as a violation of its invariant.
func TestTheChecksOfTheOutboxReportEachViolation(t *testing.T) {
	for _, c := range []struct {
		defect, invariant, want string
	}{
		{"duplicate", "EV-11", "stored it before with no PURGE TENANT"},
		{"lost", "EV-11", "the event is lost"},
		{"lostAfterDrop", "EV-11", "the event is lost"},
		{"ackUnstored", "EV-11", "as stored, and no receiver stored it"},
		{"order", "EV-11", "after the event at the position"},
		{"early", "EV-11", "which is not after its emitted_at"},
		{"emittedAt", "EV-11", "with the emitted_at"},
		{"causedBy", "EV-11", "with the caused_by"},
		{"rolledBack", "EV-11", "which no committed entry emitted"},
		{"paused", "EV-11", "while PAUSE OUTBOX holds the outbox"},
		{"ackEarly", "EV-11", "which is not after its store"},
		{"retireEarly", "EV-11", "before its sender acknowledged the store"},
		{"inboxLost", "EV-11", "neither retires it nor purges the receiver"},
		{"payloadEarly", "EV-11", "which the outbox of the sender still holds"},
		{"retiredEarlyDelete", "EV-11", "before two hours after the ack"},
		{"fencedDst", "TN-4", "for the receiver 2/\"b\", which is fenced"},
		{"fencedSrc", "TN-4", "which was fenced from its emit"},
		{"purgeNoRanges", "TN-2", "deletes no range of the sender keys of outbox_meta"},
		{"purgeNoRanges", "TN-2", "the shard holds"},
		{"purgeLeftover", "TN-2", "deletes no range of the keys of outbox_payload of the hour"},
		{"unforcedPurge", "TN-2", "in a PURGE TENANT without FORCE"},
		{"postPurgeDelivery", "TN-2", "emitted before the PURGE TENANT"},
		{"sweepOmitted", "SE-8", "the payload of the event"},
		{"retiredSweepOmitted", "SE-8", "the retired record of the store"},
	} {
		t.Run(c.defect, func(t *testing.T) {
			vs := outboxHistory(t, c.defect)
			if !slices.ContainsFunc(vs, func(v history.Violation) bool {
				return v.Invariant == c.invariant && strings.Contains(v.Message, c.want)
			}) {
				t.Fatalf("the checks of the outbox found %v, want a violation of %s with %q", vs, c.invariant, c.want)
			}
		})
	}
}

// The checks of the outbox read nothing of an entry that writes no key of
// the outbox, purges no tenant, and changes no fence.
func TestTheChecksOfTheOutboxSkipAnEntryWithoutTheOutbox(t *testing.T) {
	c := newOutboxChecker(nil, 0)
	if err := c.apply(outboxEntry{lsn: 1, shard: obShardA, at: obStart}); err != nil {
		t.Fatal(err)
	}
	if len(c.shards) != 0 || len(c.finish()) != 0 {
		t.Fatalf("an entry without the outbox left the shards %v", c.shards)
	}
}

// obWant fails t unless vs has a violation of invariant with want in its
// message, or, when invariant is empty, unless vs is empty.
func obWant(t *testing.T, vs []history.Violation, invariant, want string) {
	t.Helper()
	if invariant == "" {
		if len(vs) > 0 {
			t.Fatalf("the checks of the outbox found violations in a run that keeps their rules: %v", vs)
		}
		return
	}
	if !slices.ContainsFunc(vs, func(v history.Violation) bool {
		return v.Invariant == invariant && strings.Contains(v.Message, want)
	}) {
		t.Fatalf("the checks of the outbox found %v, want a violation of %s with %q", vs, invariant, want)
	}
}

// A transaction may run PURGE TENANT FORCE and then EMIT ASYNC INTO for the
// tenant: its entry writes the keys of the new event after the ranges of
// the purge, and they stay. A key that the tenant had before the entry and
// that no range of the purge deletes is still left.
func TestTheChecksOfTheOutboxKeepTheEventsThatATransactionEmitsAfterItsPurgeTenant(t *testing.T) {
	for _, c := range []struct {
		name, omit, invariant, want string
	}{
		{"emitAfterPurge", "", "", ""},
		{"keyBeforePurgeLeft", "lastHour", "TN-2", "the shard holds 1 keys of the outbox of the tenant"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newObHistory(t, "")
			g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
			h.emit(obShardA, g, 1)
			at := h.at + 1
			muts := h.purgeMuts(obShardA, obA, c.omit)
			evs, emits := h.emitMuts(obShardA, at, g, 1)
			h.commitAt(obShardA, at, slices.Concat(muts, emits), outboxPurge{tenant: obA, force: true})
			h.deliver(obShardB, evs...)
			h.ack(obShardA, obB, evs)
			obWant(t, h.c.finish(), c.invariant, c.want)
		})
	}
}

// The sender may commit the discard of an event after the drop of its
// target before the entry of Meta that drops it in the commit order, when
// its catalog is older: the discard is allowed when its commit time is at
// or after the commit time of the drop, and the event is lost when the
// discard commits before the drop.
func TestTheChecksOfTheOutboxAllowADiscardOfADroppedTargetByTheCommitTimes(t *testing.T) {
	for _, c := range []struct {
		name      string
		after     int64
		invariant string
	}{
		{"afterDrop", 1, ""},
		{"atDrop", 0, ""},
		{"beforeDrop", -1, "EV-11"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newObHistory(t, "")
			ev := h.emit(obShardA, outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 300}, 1)[0]
			dropAt := h.at + 2
			h.ackAt(obShardA, dropAt+c.after, obG, nil, ev)
			h.commitAt(string(shardmap.MetaID), dropAt, []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(300)}})
			obWant(t, h.c.finish(), c.invariant, "the event is lost")
		})
	}
}

// Whether the sender was fenced at the emit of an event follows the order
// of the entries of its shard, also when a fence and the emit have one
// commit time: an emit before the fence is not fenced, and an emit after
// it is.
func TestTheChecksOfTheOutboxOrderAFenceAndAnEmitOfOneCommitTimeByTheShard(t *testing.T) {
	for _, c := range []struct {
		name      string
		fenceLast bool
		invariant string
	}{
		{"emitThenFence", true, ""},
		{"fenceThenEmit", false, "TN-4"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newObHistory(t, "")
			g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
			at := h.at + 1
			if !c.fenceLast {
				h.fenceAt(obShardA, at, obA, true)
			}
			ev := h.emitAt(obShardA, at, g, 1)[0]
			if c.fenceLast {
				h.fenceAt(obShardA, at, obA, true)
			}
			h.deliverAt(obShardB, at+1, ev)
			obWant(t, h.c.finish(), c.invariant, "which was fenced from its emit")
		})
	}
}

// A receiver that appends an emitted event without the record of its
// store, or appends it twice in one entry, stores it more than once.
func TestTheChecksOfTheOutboxReportAnAppendOfAnEventWithoutItsRecord(t *testing.T) {
	g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	t.Run("appendWithoutRecord", func(t *testing.T) {
		h := newObHistory(t, "")
		ev := h.emit(obShardA, g, 1)[0]
		h.deliver(obShardB, ev)
		at := h.at + 1
		h.commitAt(obShardB, at, []logentry.Mutation{h.appendMut(at, ev)})
		obWant(t, h.c.finish(), "EV-11", "records no store of it")
	})
	t.Run("appendTwiceInOneEntry", func(t *testing.T) {
		h := newObHistory(t, "")
		ev := h.emit(obShardA, g, 1)[0]
		at := h.at + 1
		h.commitAt(obShardB, at, []logentry.Mutation{
			h.appendMut(at, ev), h.appendMut(at, ev),
			logentry.TablePut{Key: h.must(outboxkey.InboxDedupEventKey(g.Dst, ev.id)), Value: outboxkey.EncodeDedupCommittedAt(ids.EpochMicros(at))},
		})
		obWant(t, h.c.finish(), "EV-11", "of EMIT ASYNC INTO twice")
	})
}

// A PURGE TENANT without FORCE removes no event that the sender has not
// acknowledged, also when its receiver stored it.
func TestTheChecksOfTheOutboxReportAnUnforcedPurgeOfAStoredEventBeforeItsAck(t *testing.T) {
	h := newObHistory(t, "")
	ev := h.emit(obShardA, outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}, 1)[0]
	h.deliver(obShardB, ev)
	h.purge(obShardA, obA, false, "")
	obWant(t, h.c.finish(), "TN-2", "in a PURGE TENANT without FORCE of the sender, which did not acknowledge its store")
}

// An entry of the receiver can come before the entry of the emit in the
// commit order: its appends of the event without the record of its store are
// still reported.
func TestTheChecksOfTheOutboxReportAnAppendThatComesBeforeItsEmit(t *testing.T) {
	g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	for _, c := range []struct {
		name, want    string
		stored, twice bool
	}{
		{"appendWithoutRecord", "records no store of it", false, false},
		{"appendAgainAfterTheStore", "records no store of it", true, false},
		{"appendTwiceWithoutRecord", "of EMIT ASYNC INTO twice", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newObHistory(t, "")
			at := h.at + 1
			evs, emits := h.emitMuts(obShardA, at, g, 1)
			if c.stored {
				h.deliverAt(obShardB, at+1, evs...)
			}
			muts := []logentry.Mutation{h.appendMut(at+2, evs[0])}
			if c.twice {
				muts = append(muts, h.appendMut(at+2, evs[0]))
			}
			h.commitAt(obShardB, at+2, muts)
			h.commitAt(obShardA, at, emits)
			obWant(t, h.c.finish(), "EV-11", c.want)
		})
	}
}

// One entry may emit an event and purge its sender: a receiver must not
// store the event after a purge that comes after the emit, and may store it
// after a purge that comes before.
func TestTheChecksOfTheOutboxOrderAnEmitAndAPurgeOfOneEntry(t *testing.T) {
	g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	for _, c := range []struct {
		name            string
		purgeLast       bool
		invariant, want string
	}{
		{"emitThenPurge", true, "TN-2", "emitted before the PURGE TENANT"},
		{"purgeThenEmit", false, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newObHistory(t, "")
			at := h.at + 1
			var purge []logentry.Mutation
			if !c.purgeLast {
				purge = h.purgeMuts(obShardA, obA, "")
			}
			evs, emits := h.emitMuts(obShardA, at, g, 1)
			muts := slices.Concat(purge, emits)
			if c.purgeLast {
				muts = slices.Concat(emits, h.purgeMuts(obShardA, obA, ""))
			}
			h.commitAt(obShardA, at, muts, outboxPurge{tenant: obA, force: true})
			h.deliver(obShardB, evs...)
			if !c.purgeLast {
				h.ack(obShardA, obB, evs)
			}
			obWant(t, h.c.finish(), c.invariant, c.want)
		})
	}
}

// One entry may purge a tenant, emit for it, and purge it again: the keys of
// the event must not stay after the second purge.
func TestTheChecksOfTheOutboxReportAKeyThatTheSecondPurgeOfOneEntryLeaves(t *testing.T) {
	g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	h := newObHistory(t, "")
	h.emit(obShardA, g, 1)
	at := h.at + 1
	first := h.purgeMuts(obShardA, obA, "")
	_, emits := h.emitMuts(obShardA, at, g, 1)
	second := h.purgeMuts(obShardA, obA, "lastHour")
	p := outboxPurge{tenant: obA, force: true}
	h.commitAt(obShardA, at, slices.Concat(first, emits, second), p, p)
	obWant(t, h.c.finish(), "TN-2", "the shard holds 1 keys of the outbox of the tenant")
}

// The sender of a stored event removes it with its ack, or discards it.
func TestTheChecksOfTheOutboxReportARemovalOfAStoredEventWithoutItsAck(t *testing.T) {
	g := outboxkey.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	for _, c := range []struct {
		name            string
		dropped         bool
		invariant, want string
	}{
		{"lostAck", false, "EV-11", "with no ack of the store"},
		{"dropOutbox", true, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newObHistory(t, "")
			ev := h.emit(obShardA, g, 1)[0]
			h.deliver(obShardB, ev)
			if c.dropped {
				// A request whose end the run does not know.
				h.c.drops = append(h.c.drops, outboxDrop{tenant: obA, start: h.at + 1})
			}
			h.discard(obShardA, ev)
			obWant(t, h.c.finish(), c.invariant, c.want)
		})
	}
}

// storeOf returns the entry of the receiver tenantB on shard_2 that stores
// the event e of EMIT ASYNC INTO in the Stream ev_keep with the record of
// the store, or without it when record is false.
func storeOf(t *testing.T, e logentry.StreamEvent, record bool) streamCommit {
	t.Helper()
	cm := streamCommit{op: -1, shard: "shard_2", events: []streamEventOf{{keepID, e}}}
	if record {
		key, err := outboxkey.InboxDedupEventKey(keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tenantB), e.EventID)
		if err != nil {
			t.Fatal(err)
		}
		cm.outbox = []logentry.Mutation{logentry.TablePut{Key: key, Value: outboxkey.EncodeDedupCommittedAt(ids.EpochMicros(e.VisibleAt))}}
	}
	return cm
}

// The checks of the Streams take the events that the delivery of EMIT ASYNC
// INTO stores, in entries without a batch with the records of the stores,
// and leave them to the checks of the outbox. An entry without a batch that
// appends an event without its record breaks TX-2.
func TestStreamChecksTakeTheStoresOfEmitAsync(t *testing.T) {
	h := goodStreamHistory(t)
	h.commits = append(h.commits, storeOf(t, eventOf(tenantB, 2, 9, 0, 1), true))
	if vs := h.check(); len(vs) != 0 {
		t.Fatalf("the checks of the Streams reported %v for a store of EMIT ASYNC INTO, want none", vs)
	}
	h = goodStreamHistory(t)
	h.commits = append(h.commits, storeOf(t, eventOf(tenantB, 2, 9, 0, 1), false))
	wantStreamViolation(t, h.check(), "TX-2", "has no batch, and appends 1 events, such as e9.0")
}

// A PURGE TENANT of a receiver deletes the records of its stores, so the
// delivery can store an event of EMIT ASYNC INTO again with its event ID:
// EV-1 takes the event ID as new. Without the purge, the second store of
// the event ID breaks EV-1.
func TestStreamChecksTakeAStoreAgainAfterAPurgeOfTheReceiver(t *testing.T) {
	for _, purge := range []bool{true, false} {
		h := &streamHistory{t: t}
		first := eventOf(tenantB, 1, 9, 0, 1)
		again := first
		again.Seq, again.VisibleAt = 2, first.VisibleAt+1000
		h.commits = []streamCommit{storeOf(t, first, true)}
		if purge {
			op := h.addOp(history.MethodExecuteTx, tenantB, history.OK, &history.Response{}, history.Step{SQL: "PURGE TENANT"})
			h.commits = append(h.commits, streamCommit{op: op, shard: "shard_2", more: []logentry.Mutation{purgeRange(t, keepID, tenantB)}})
		}
		h.commits = append(h.commits, storeOf(t, again, true))
		vs := h.check()
		if purge && len(vs) != 0 {
			t.Fatalf("the checks of the Streams reported %v for a store again after a purge of the receiver, want none", vs)
		}
		if !purge {
			wantStreamViolation(t, vs, "EV-1", "has the event ID of the event e9.0")
		}
	}
}

// The checks predict the failures of EMIT ASYNC INTO as of an EMIT, except
// that its receiver is the column of TENANT KEY alone: a statement that
// leaves that column out fails with INVALID_REQUEST, and one that names
// another tenant than its transaction does not fail. A form that the model
// does not run, such as a FROM of a table, gives no prediction.
func TestTheChecksPredictTheFailuresOfEmitAsync(t *testing.T) {
	c := goodStreamHistory(t).checker()
	tenantType := types.NominalOf(types.NominalTarget{ID: sqlmodel.TenantType, Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))
	cols := append([]catalog.Column{{ID: 9, Name: "g", Type: tenantType}}, workload.EventDecodeColumns...)
	c.streams.tables["ten_ev"] = sqlmodel.EventTable(77, catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: cols, MaxColumnID: 9, TenantColumn: 9, TenantType: ids.TenantTypeID(sqlmodel.TenantType)}})
	for _, f := range []struct {
		sql  string
		want sqlmodel.Failures
	}{
		{"EMIT ASYNC INTO ten_ev (type, payload) VALUES ('x', X'00')", sqlmodel.FailInvalid},
		{"EMIT ASYNC INTO ten_ev (g, type, payload) VALUES ('" + tenantB + "', 'x', X'00')", 0},
		{"EMIT ASYNC INTO ten_ev (g, type) VALUES ('" + tenantB + "', 'x')", sqlmodel.FailNotNull},
		{"EMIT ASYNC INTO ten_ev (g, type, payload) VALUES (h.g, 'x', X'00') FROM holders AS h", 0},
	} {
		p, perr := syntax.Parse(f.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		_, err := c.emitFails(p.Statement.(*syntax.Emit), nil, tenantA, time.Unix(1, 0))
		var got sqlmodel.Failures
		if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
			got = fe.Fails
		} else if err != nil {
			t.Fatalf("emitFails of %q: %v", f.sql, err)
		}
		if got != f.want {
			t.Errorf("emitFails of %q in a batch of %s = %v, want %v", f.sql, tenantA, got, f.want)
		}
	}
}
