package check

import (
	"encoding/binary"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
	obStart = 400_000*keyspace.MicrosPerHour + 1_000
)

// obEvent is an event that a history of the outbox emitted.
type obEvent struct {
	id       [16]byte
	g        keyspace.OutboxGroup
	pos      keyspace.OutboxPos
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
	ids     uint64
	seq     uint64
	defect  string
	retired map[string][]uint64
	emitted map[keyspace.Tenant][]uint64
	groups  map[keyspace.OutboxGroup]int64
}

func newObHistory(t *testing.T, defect string) *obHistory {
	return &obHistory{
		t: t, model: newTxModel(), c: newOutboxChecker(nil, 0), at: obStart, local: map[string]uint64{}, defect: defect,
		retired: map[string][]uint64{}, emitted: map[keyspace.Tenant][]uint64{}, groups: map[keyspace.OutboxGroup]int64{},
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
	if err := h.c.apply(outboxEntryOf(h.lsn, shard, at, ch, purges)); err != nil {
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
func (h *obHistory) hour() uint64 { return uint64(h.at+1) / keyspace.MicrosPerHour }

// emit commits n events of the group g on shard, which settled causedBy.
func (h *obHistory) emit(shard string, g keyspace.OutboxGroup, n uint32) []*obEvent {
	h.t.Helper()
	at, hour, local := h.at+1, h.hour(), h.local[shard]+1
	var (
		evs  []*obEvent
		muts []logentry.Mutation
	)
	for ord := range n {
		h.ids++
		ev := &obEvent{g: g, pos: keyspace.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: local, EmitOrdinal: ord}, shard: shard, at: at, causedBy: [][16]byte{{0xca, byte(h.ids)}}}
		binary.BigEndian.PutUint64(ev.id[8:], h.ids)
		emittedAt := at
		if h.defect == "emittedAt" {
			emittedAt--
		}
		payload, err := keyspace.EncodeOutboxPayload(keyspace.OutboxPayload{EventID: ev.id, EmittedAtMicros: emittedAt, CatalogVersion: 1, OriginShardID: shard, Columns: []byte{1}, CausedBy: ev.causedBy})
		if err != nil {
			h.t.Fatal(err)
		}
		muts = append(muts,
			logentry.TablePut{Key: h.must(keyspace.OutboxEntryKey(g, ev.pos)), Value: keyspace.EncodeOutboxEntry(keyspace.OutboxEntry{EmitHour: hour, EmittedAtMicros: at, EventID: ev.id, RetainedSize: 10})},
			logentry.TablePut{Key: h.must(keyspace.OutboxPayloadKey(hour, g, ev.pos)), Value: payload},
		)
		evs = append(evs, ev)
	}
	if _, ok := h.groups[g]; !ok {
		h.groups[g] = at
		muts = append(muts, logentry.TablePut{Key: h.must(keyspace.OutboxGroupAgeKey(at, g))})
	}
	h.emitted[g.Src] = append(h.emitted[g.Src], hour)
	h.commit(shard, muts)
	return evs
}

// deliver commits the stores of evs on shard at the next time.
func (h *obHistory) deliver(shard string, evs ...*obEvent) { h.deliverAt(shard, h.at+1, evs...) }

// deliverAt commits the stores of evs on shard at the time at.
func (h *obHistory) deliverAt(shard string, at int64, evs ...*obEvent) {
	h.t.Helper()
	var muts []logentry.Mutation
	for _, ev := range evs {
		h.seq++
		se := logentry.StreamEvent{EventID: ev.id, Seq: h.seq, EmittedAt: ev.at, VisibleAt: at, CausedBy: ev.causedBy, Payload: []byte{1}}
		if h.defect == "causedBy" {
			se.CausedBy = nil
		}
		if id, ok := ev.g.Dst.ID(); ok {
			se.HasTenant, se.TenantTypeID, se.Tenant = true, ev.g.Dst.TypeID(), id
		}
		data, err := logentry.EncodeStreamEvent(se)
		if err != nil {
			h.t.Fatal(err)
		}
		muts = append(muts,
			logentry.StreamAppend{Stream: logentry.StreamID(ev.g.Target), Position: h.seq, Events: [][]byte{data}},
			logentry.TablePut{Key: h.must(keyspace.InboxDedupEventKey(ev.g.Dst, ev.id)), Value: keyspace.EncodeDedupCommittedAt(at)},
		)
		ev.storedAt = at
	}
	h.commitAt(shard, at, muts)
}

// ack commits on shard the removal of evs after the stores of the events
// stored, which the receiver dst stored.
func (h *obHistory) ack(shard string, dst keyspace.Tenant, stored []*obEvent, notStored ...*obEvent) {
	h.ackAt(shard, h.at+1, dst, stored, notStored...)
}

func (h *obHistory) ackAt(shard string, at int64, dst keyspace.Tenant, stored []*obEvent, notStored ...*obEvent) {
	h.t.Helper()
	var (
		muts []logentry.Mutation
		ids  [][16]byte
	)
	for _, ev := range slices.Concat(stored, notStored) {
		muts = append(muts, logentry.TableDelete{Key: h.must(keyspace.OutboxEntryKey(ev.g, ev.pos))})
	}
	for _, ev := range stored {
		ids = append(ids, ev.id)
	}
	if len(ids) > 0 {
		v, err := keyspace.EncodeOutboxRetire(keyspace.OutboxRetire{AckTimeMicros: at, EventIDs: ids})
		if err != nil {
			h.t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: h.must(keyspace.OutboxPendingRetireKey(dst, h.local[shard]+1)), Value: v})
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
			logentry.TableDelete{Key: h.must(keyspace.InboxDedupEventKey(dst, ev.id))},
			logentry.TablePut{Key: h.must(keyspace.RetiredDedupKey(hour, dst, ev.id)), Value: keyspace.EncodeDedupCommittedAt(ev.storedAt)},
		)
	}
	h.retired[shard] = append(h.retired[shard], hour)
	h.commit(shard, muts)
}

// sweep commits on shard the deletion of the payloads of the hour hour.
func (h *obHistory) sweep(shard string, hour uint64) {
	span := keyspace.OutboxPayloadGroupSpan(hour)
	h.commit(shard, []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}})
}

// sweepRetired commits on shard the deletion of the retired records of each
// hour that it retired in.
func (h *obHistory) sweepRetired(shard string) {
	var muts []logentry.Mutation
	for _, hour := range slices.Compact(slices.Sorted(slices.Values(h.retired[shard]))) {
		span := keyspace.RetiredDedupGroupSpan(hour)
		muts = append(muts, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	}
	h.commit(shard, muts)
}

// purge commits on shard the PURGE TENANT of tenant, with FORCE when force
// is true. omit leaves out the ranges of the outbox, or the range of the
// payloads of the last hour of the tenant.
func (h *obHistory) purge(shard string, tenant keyspace.Tenant, force bool, omit string) {
	h.t.Helper()
	var muts []logentry.Mutation
	ranges := []func() (keyspace.Span, error){
		func() (keyspace.Span, error) { return keyspace.OutboxSenderMetaSpan(tenant.Scope()) },
		func() (keyspace.Span, error) { return keyspace.InboxDedupSpan(tenant.Scope()) },
	}
	hours := slices.Compact(slices.Sorted(slices.Values(h.emitted[tenant])))
	if omit == "lastHour" {
		hours = hours[:len(hours)-1]
	}
	for _, hour := range hours {
		ranges = append(ranges, func() (keyspace.Span, error) { return keyspace.OutboxPayloadSpan(hour, tenant.Scope()) })
	}
	for _, hour := range slices.Compact(slices.Sorted(slices.Values(h.retired[shard]))) {
		ranges = append(ranges, func() (keyspace.Span, error) { return keyspace.RetiredDedupSpan(hour, tenant.Scope()) })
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
				muts = append(muts, logentry.TableDelete{Key: h.must(keyspace.OutboxGroupAgeKey(at, g))})
				delete(h.groups, g)
			}
		}
	}
	h.commit(shard, muts, outboxPurge{tenant: tenant, force: force})
}

// fence commits on shard a fence of tenant, or its removal.
func (h *obHistory) fence(shard string, tenant keyspace.Tenant, fenced bool) {
	key := h.must(keyspace.TenantFenceKey(tenant))
	if !fenced {
		h.commit(shard, []logentry.Mutation{logentry.TableDelete{Key: key}})
		return
	}
	h.commit(shard, []logentry.Mutation{logentry.TablePut{Key: key, Value: keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{1}, FencedAtMicros: h.at + 1})}})
}

// pause commits on Meta the state of the outbox paused.
func (h *obHistory) pause(paused bool) {
	h.t.Helper()
	v, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: paused})
	if err != nil {
		h.t.Fatal(err)
	}
	h.commit(shardmap.MetaID, []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: v}})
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
	gAB := keyspace.OutboxGroup{Src: obA, Dst: obB, Target: 100}
	gAG := keyspace.OutboxGroup{Src: obA, Dst: obG, Target: 200}
	gGB := keyspace.OutboxGroup{Src: obG, Dst: obB, Target: 100}
	first := h.emit(obShardA, gAB, 3)
	e1, e2, e3 := first[0], first[1], first[2]
	if defect == "payloadEarly" {
		h.sweep(obShardA, h.hour())
	}
	eg := h.emit(obShardA, gAG, 1)[0]
	eG := h.emit(shardmap.GlobalID, gGB, 1)[0]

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
	h.deliver(shardmap.GlobalID, eg)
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
	h.ack(shardmap.GlobalID, obB, []*obEvent{eG})
	switch defect {
	case "retireEarly":
		h.retire(obShardB, obB, e2, e3, e4, e5, eG)
	case "inboxLost":
		k := h.must(keyspace.InboxDedupEventKey(obB, e1.id))
		h.commit(obShardB, []logentry.Mutation{logentry.TableDelete{Key: k}})
		h.retire(obShardB, obB, e2, e3, e4, e5, eG)
	default:
		h.retire(obShardB, obB, e1, e2, e3, e4, e5, eG)
	}
	h.retire(shardmap.GlobalID, obG, eg)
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
	h.c.drops = append(h.c.drops, outboxDrop{tenant: obA, target: gAG.Target})
	h.discard(obShardA, e8)
	// The target of e9 is dropped.
	e9 := h.emit(obShardA, keyspace.OutboxGroup{Src: obA, Dst: obB, Target: 300}, 1)[0]
	h.commit(shardmap.MetaID, []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(300)}})
	h.discard(obShardA, e9)
	// A cutoff of DROP OUTBOX TO b drops e10, which the ack removes as not
	// stored.
	e10 := h.emit(obShardA, gAB, 1)[0]
	cutoff := h.must(keyspace.InboxDedupCutoffKey(obB, 0, obShardA))
	h.commit(obShardB, []logentry.Mutation{logentry.TablePut{Key: cutoff, Value: keyspace.EncodeOutboxCutoff(keyspace.OutboxCutoff{Epoch: 1, LSN: e10.pos.SourceLSN})}})
	h.ack(obShardA, obB, nil, e10)

	h.at += 4 * keyspace.MicrosPerHour
	h.sweep(obShardA, uint64(obStart)/keyspace.MicrosPerHour)
	if defect != "sweepOmitted" {
		h.sweep(shardmap.GlobalID, uint64(obStart)/keyspace.MicrosPerHour)
	}
	h.sweepRetired(obShardB)
	if defect != "retiredSweepOmitted" {
		h.sweepRetired(shardmap.GlobalID)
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
