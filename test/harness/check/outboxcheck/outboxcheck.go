package outboxcheck

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The checks of the outbox follow the events of EMIT ASYNC INTO through the
// committed entries of a run on the shards of one node: the keys of the
// kinds outbox_meta, outbox_payload, inbox_dedup, and retired_dedup, and the
// control_state key, which the entries write and delete (entryChanges.outbox),
// with the events that the entries append, the fences of the tenants, the
// objects that the entries drop, and the tenants that the entries purge.
//
// The commit order of a run on several shards keeps the order of the entries
// of each shard, and puts each entry of a Data Shard after the entry of Meta
// whose catalog version the shard had: the checks compare the entries of
// one shard in that order, and the state of the outbox of the catalog
// (PAUSE OUTBOX) with each entry of a Data Shard. The order of the entries of
// two Data Shards is not the order of their commits, so the checks compare
// those by their commit times: the shards of one node take their commit
// times from one clock, in the order of their decisions. The entries of the
// shard of a tenant keep the order of its fence and of its events, so the
// checks read whether a tenant was fenced at an entry of its shard in the
// order of the entries of that shard. The checks that need both the sender
// and the receiver of an event run after the last entry (finish), as an
// entry of the receiver can come before the entry of the emit in the commit
// order.
//
// An event is emitted by the entry that writes its outbox_meta key of the
// order of its group (OutboxEntryKind) and its outbox_payload key. It is
// stored by the entry that writes its inbox_dedup key and appends it to its
// target: an entry that appends an emitted event without that key, or
// appends one event twice, stores it without its record. It is acknowledged
// by the entry that deletes its outbox_meta key and writes the IDs of the
// stored events in a key of the kind OutboxPendingRetire. Its record of the
// store is retired by the entry that deletes its inbox_dedup key and writes
// its retired_dedup key.
//
//   - EV-11: each stored event was emitted by a committed entry: an event of a
//     transaction that rolled back is not stored. The store keeps the event
//     ID, the emitted_at, and the caused_by of the emit, has the tenant of the
//     receiver and the target of the group, and is visible at its commit time
//     T3, after the commit time T1 of the emit, which is its emitted_at. A
//     receiver stores an event once, unless a PURGE TENANT of the receiver
//     comes between the stores. The stores of one group (sender, receiver,
//     target) are in the order of their positions, which is the commit order
//     of the sender. No receiver stores an event while PAUSE OUTBOX holds the
//     outbox at its catalog version. The ack of a stored event is at a commit
//     time T4 after each of its stores, and the retirement of the record of a
//     store comes after the ack. An event that the sender removes and that no
//     receiver stored is discarded by a PURGE TENANT FORCE of the sender in
//     the same entry, by DROP OUTBOX while the request runs, by a cutoff of
//     DROP OUTBOX TO that the receiver recorded before, or at or after the
//     commit time of the drop of its target: otherwise it is lost. No entry
//     deletes the payload of an event that the outbox of the sender still
//     holds, the record of a store without its retirement or a PURGE TENANT of
//     the receiver, or a retired record before two hours after the ack.
//   - TN-4: no receiver stores an event of a receiver that is fenced, or of
//     a sender that was fenced from the emit up to the store.
//   - TN-2: a PURGE TENANT deletes in its entry the range of the sender keys
//     of the tenant in outbox_meta, the range of its inbox_dedup keys, and
//     the range of each hour of outbox_payload and retired_dedup that holds
//     its keys, and leaves no key of the tenant in them, nor a key of a
//     group of the tenant among the keys of the delivery of the shard,
//     except the keys that the entry writes after those ranges, which a
//     later statement of its transaction (EMIT ASYNC INTO) wrote. A PURGE
//     TENANT without FORCE removes no event of the tenant that its sender
//     has not acknowledged. No receiver stores an event of the tenant
//     emitted before a PURGE TENANT after the commit time of the purge.
//   - SE-8: when the history says that the background work of the node had
//     ended at a time (settled), the outbox_payload key of each removed
//     event is deleted by then, if its hour had passed and every event of
//     its hour on its shard was removed, or if its hour ended twenty hours
//     before, and each retired_dedup key is deleted by then, if two hours
//     had passed after the end of its hour.

// The times of the sweeps of the hours of the outbox, in microseconds.
const (
	// retiredHoldMicros is the time from the ack of an event before the
	// receiver deletes its retired record.
	retiredHoldMicros = 2 * outboxkey.MicrosPerHour
	// partialSweepMicros is the time from the end of the hour of a payload
	// after which the sender deletes it after its removal, also while other
	// events of the hour wait.
	partialSweepMicros = 20 * outboxkey.MicrosPerHour
)

// outboxEntry is what the checks of the outbox read of one committed entry:
// its LSN in the commit order, its shard, its commit time in microseconds
// since the Unix epoch, the mutations of entryChanges.outbox, the events
// that it appends, the writes of the fences of the tenants, the objects
// that it drops, and the tenants that it purges.
type outboxEntry struct {
	lsn     logentry.LSN
	shard   ids.ShardID
	at      ids.EpochMicros
	muts    []logentry.Mutation
	appends []logentry.StreamAppend
	fences  []checkcore.FenceWrite
	dropped []catalog.ObjectID
	purges  []outboxPurge
}

// outboxPurge is a PURGE TENANT of tenant, with FORCE when force is true.
type outboxPurge struct {
	tenant keyspace.Tenant
	force  bool
}

// outboxDrop is a DROP OUTBOX of a run: FROM the sender tenant, or TO the
// receiver tenant when to is true, of the events to target, or to every
// target for 0. It discards the events that the senders remove at the
// commit times from start up to end, which hold the request, or from start on
// for an end of 0, when the run does not know the end of the request.
type Drop struct {
	to         bool
	tenant     keyspace.Tenant
	target     ids.ObjectID
	start, end int64
}

// outboxEntryOf returns what the checks of the outbox read of the committed
// entry at lsn on shard, at the commit time at, whose changes are ch and
// whose batch purges the tenants purges.
func outboxEntryOf(lsn logentry.LSN, shard ids.ShardID, at ids.EpochMicros, ch ApplyChanges, purges []outboxPurge) outboxEntry {
	e := outboxEntry{lsn: lsn, shard: shard, at: at, muts: ch.Outbox, fences: ch.Fences, dropped: ch.DroppedObjects, purges: purges}
	for _, m := range ch.Events {
		if a, ok := m.(logentry.StreamAppend); ok {
			e.appends = append(e.appends, a)
		}
	}
	return e
}

// outboxKeyKind is the kind of a key of the events of EMIT ASYNC INTO.
type outboxKeyKind uint8

const (
	outboxMetaKey outboxKeyKind = iota + 1
	outboxPayloadKey
	inboxDedupKey
	retiredDedupKey
)

// outboxGroupID names the keys of one kind that one range of the keyspace
// holds: the outbox_meta or the inbox_dedup keys of a tenant, or the
// outbox_payload or the retired_dedup keys of a tenant in an hour.
type outboxGroupID struct {
	kind   outboxKeyKind
	hour   uint64
	tenant keyspace.Tenant
}

// outboxKeys are the live keys of one group, and the range that holds them.
type outboxKeys struct {
	span keyspace.Span
	keys map[string][]byte
}

// outboxShard is the live keys of the events of EMIT ASYNC INTO of one shard,
// by their groups, so that a deletion of a range visits only the groups
// that it overlaps.
type outboxShard struct {
	groups map[outboxGroupID]*outboxKeys
}

// groupOf returns the group of key.
func groupOf(key []byte) (outboxGroupID, keyspace.Span, error) {
	kind, ok := keys.KindOf(key)
	if !ok {
		return outboxGroupID{}, keyspace.Span{}, fmt.Errorf("the key %x has no kind", key)
	}
	var (
		id   outboxGroupID
		span keyspace.Span
		err  error
	)
	switch kind {
	case keys.OutboxMeta:
		id.kind = outboxMetaKey
		if id.tenant, _, err = outboxkey.DecodeOutboxMetaPrefix(key); err == nil {
			span, err = outboxkey.OutboxMetaSpan(id.tenant.Scope())
		}
	case keys.OutboxPayload:
		id.kind = outboxPayloadKey
		if id.hour, id.tenant, _, err = outboxkey.DecodeOutboxPayloadPrefix(key); err == nil {
			span, err = outboxkey.OutboxPayloadSpan(id.hour, id.tenant.Scope())
		}
	case keys.InboxDedup:
		id.kind = inboxDedupKey
		if id.tenant, _, err = outboxkey.DecodeInboxDedupPrefix(key); err == nil {
			span, err = outboxkey.InboxDedupSpan(id.tenant.Scope())
		}
	case keys.RetiredDedup:
		id.kind = retiredDedupKey
		if id.hour, id.tenant, _, err = outboxkey.DecodeRetiredDedupPrefix(key); err == nil {
			span, err = outboxkey.RetiredDedupSpan(id.hour, id.tenant.Scope())
		}
	default:
		return outboxGroupID{}, keyspace.Span{}, fmt.Errorf("the key %x is not a key of the events of EMIT ASYNC INTO", key)
	}
	return id, span, err
}

func (s *outboxShard) put(key, value []byte) error {
	id, span, err := groupOf(key)
	if err != nil {
		return err
	}
	g := s.groups[id]
	if g == nil {
		g = &outboxKeys{span: span, keys: map[string][]byte{}}
		s.groups[id] = g
	}
	g.keys[string(key)] = value
	return nil
}

// del deletes key, and calls removed with it and its value when it was live.
func (s *outboxShard) del(key []byte, removed func(key string, value []byte) error) error {
	id, _, err := groupOf(key)
	if err != nil {
		return err
	}
	g := s.groups[id]
	if g == nil {
		return nil
	}
	value, ok := g.keys[string(key)]
	if !ok {
		return nil
	}
	delete(g.keys, string(key))
	if len(g.keys) == 0 {
		delete(s.groups, id)
	}
	return removed(string(key), value)
}

// delRange deletes the keys from lower up to upper, and calls removed with
// each live key, in the order of the keys, and its value.
func (s *outboxShard) delRange(lower, upper []byte, removed func(key string, value []byte) error) error {
	var hit []string
	for _, g := range s.groups {
		if bytes.Compare(g.span.Start, upper) >= 0 || bytes.Compare(lower, g.span.End) >= 0 {
			continue
		}
		for k := range g.keys {
			if k >= string(lower) && k < string(upper) {
				hit = append(hit, k)
			}
		}
	}
	slices.Sort(hit)
	for _, k := range hit {
		if err := s.del([]byte(k), removed); err != nil {
			return err
		}
	}
	return nil
}

// tenantKeys returns the live keys of tenant in the groups of the kind
// kind, in their order.
func (s *outboxShard) tenantKeys(kind outboxKeyKind, tenant keyspace.Tenant) []string {
	var out []string
	for id, g := range s.groups {
		if id.kind == kind && id.tenant == tenant {
			out = slices.AppendSeq(out, maps.Keys(g.keys))
		}
	}
	slices.Sort(out)
	return out
}

// hoursOf returns the hours of the groups of the kind kind of tenant that
// hold a key, in increasing order.
func (s *outboxShard) hoursOf(kind outboxKeyKind, tenant keyspace.Tenant) []uint64 {
	var out []uint64
	for id := range s.groups {
		if id.kind == kind && id.tenant == tenant {
			out = append(out, id.hour)
		}
	}
	slices.Sort(out)
	return out
}

// has reports whether key is live.
func (s *outboxShard) has(key []byte) bool {
	id, _, err := groupOf(key)
	if err != nil {
		return false
	}
	g := s.groups[id]
	if g == nil {
		return false
	}
	_, ok := g.keys[string(key)]
	return ok
}

// outboxEvent is an event that a committed entry emitted.
type outboxEvent struct {
	id        [16]byte
	g         outboxkey.OutboxGroup
	pos       outboxkey.OutboxPos
	shard     ids.ShardID
	lsn       logentry.LSN
	emittedAt ids.EpochMicros
	hour      uint64
	causedBy  [][16]byte
	// removal is the first entry that removed the event from the outbox of
	// its sender, or nil.
	removal *outboxRemoval
	// payloadGone is the commit time of the entry that deleted its payload,
	// or 0.
	payloadGone int64
	// whilePaused says that PAUSE OUTBOX held the outbox at its emit.
	whilePaused bool
}

// outboxRemoval is the entry that removed an event from the outbox of its
// sender: its LSN and commit time, whether it acknowledged the store of the
// event, and the purge of the sender of the event in the entry, or nil.
type outboxRemoval struct {
	lsn   logentry.LSN
	at    ids.EpochMicros
	acked bool
	purge *outboxPurge
}

// outboxStore is a store of an event by a receiver: the entry, the receiver,
// the event as the target holds it and the target, and the number of the
// purges of the receiver before it.
type outboxStore struct {
	lsn    logentry.LSN
	shard  ids.ShardID
	at     ids.EpochMicros
	dst    keyspace.Tenant
	event  logentry.StreamEvent
	stream logentry.StreamID
	resets int
}

// outboxAppends is the events that an entry appends, and the events whose
// stores it records.
type outboxAppends struct {
	lsn      logentry.LSN
	shard    ids.ShardID
	appends  []logentry.StreamAppend
	recorded map[[16]byte]bool
}

// outboxRetired is a retired record of a store: its receiver and event, the
// hour and the commit time of its retirement, and the commit time of its
// deletion, or 0, with whether a PURGE TENANT of the receiver deleted it.
type outboxRetired struct {
	dst    keyspace.Tenant
	id     [16]byte
	hour   uint64
	at     ids.EpochMicros
	gone   int64
	purged bool
}

// outboxCutoffID is the receiver, the target, and the sender shard of a
// cutoff of DROP OUTBOX TO.
type outboxCutoffID struct {
	dst    keyspace.Tenant
	target ids.ObjectID
	shard  ids.ShardID
}

// outboxCutoffAt is a cutoff of DROP OUTBOX TO, and the commit time of the
// entry that recorded it.
type outboxCutoffAt struct {
	at     ids.EpochMicros
	cutoff outboxkey.OutboxCutoff
}

// outboxPurgeAt is a committed PURGE TENANT.
type outboxPurgeAt struct {
	outboxPurge
	shard ids.ShardID
	lsn   logentry.LSN
	at    ids.EpochMicros
}

// fenceChange is a change of the fence of a tenant: the LSN, the shard, and
// the commit time of its entry, and whether the tenant has a fence after it.
type fenceChange struct {
	lsn    logentry.LSN
	shard  ids.ShardID
	at     ids.EpochMicros
	fenced bool
}

// upTo reports whether the change c comes before the entry at lsn on shard,
// at the commit time at, or is that entry: in the order of the entries of
// the shard, or by the commit times for a change on another shard.
func (c fenceChange) upTo(shard ids.ShardID, lsn logentry.LSN, at ids.EpochMicros) bool {
	if c.shard == shard {
		return c.lsn <= lsn
	}
	return c.at <= at
}

// outboxChecker holds what the checks of the outbox read so far.
type Checker struct {
	// drops are the DROP OUTBOX of the run, and settled the commit time at
	// which the background work of the node had ended, or 0 when the run
	// does not say.
	drops   []Drop
	settled int64

	shards  map[ids.ShardID]*outboxShard
	events  map[[16]byte]*outboxEvent
	stores  []outboxStore
	appends []outboxAppends
	retired map[string]*outboxRetired
	// retires holds the commit times of the retirements of the records of
	// each event.
	retires map[[16]byte][]int64
	// stored holds the events that each receiver stored since its last
	// purge, and resets the number of its purges.
	stored map[keyspace.Tenant]map[[16]byte]bool
	resets map[keyspace.Tenant]int
	paused bool
	fences map[keyspace.Tenant][]fenceChange
	// dropped holds the commit time of the first drop of each object.
	dropped map[ids.ObjectID]ids.EpochMicros
	cutoffs map[outboxCutoffID][]outboxCutoffAt
	// purged holds the purges of each tenant, in the commit order.
	purged map[keyspace.Tenant][]outboxPurgeAt

	violations []history.Violation
}

func NewChecker(drops []Drop, settled int64) *Checker {
	return &Checker{
		drops: drops, settled: settled,
		shards: map[ids.ShardID]*outboxShard{}, events: map[[16]byte]*outboxEvent{}, retired: map[string]*outboxRetired{}, retires: map[[16]byte][]int64{},
		stored: map[keyspace.Tenant]map[[16]byte]bool{}, resets: map[keyspace.Tenant]int{},
		fences: map[keyspace.Tenant][]fenceChange{}, dropped: map[ids.ObjectID]ids.EpochMicros{}, cutoffs: map[outboxCutoffID][]outboxCutoffAt{},
		purged: map[keyspace.Tenant][]outboxPurgeAt{},
	}
}

func (o *Checker) add(invariant, format string, args ...any) {
	o.violations = append(o.violations, history.Violation{Check: history.CheckNameHistory, Invariant: invariant, Message: fmt.Sprintf(format, args...)})
}

// fencedAt reports whether tenant has a fence after its changes up to the
// entry at lsn on shard, at the commit time at (fenceChange.upTo).
func (o *Checker) fencedAt(tenant keyspace.Tenant, shard ids.ShardID, lsn logentry.LSN, at ids.EpochMicros) bool {
	fenced := false
	for _, c := range o.fences[tenant] {
		if c.upTo(shard, lsn, at) {
			fenced = c.fenced
		}
	}
	return fenced
}

// fencedThrough reports whether tenant had a fence from the entry at lsn on
// shard, at the commit time at, up to the commit time to.
func (o *Checker) fencedThrough(tenant keyspace.Tenant, shard ids.ShardID, lsn logentry.LSN, at, to int64) bool {
	if !o.fencedAt(tenant, shard, lsn, ids.EpochMicros(at)) {
		return false
	}
	for _, c := range o.fences[tenant] {
		if !c.upTo(shard, lsn, ids.EpochMicros(at)) && c.at <= ids.EpochMicros(to) && !c.fenced {
			return false
		}
	}
	return true
}

// entryWork is what one entry did to the events of the outbox, which apply
// checks after the mutations of the entry.
type entryWork struct {
	entryPuts   map[[16]byte]outboxkey.OutboxMetaKey
	entryValues map[[16]byte]outboxkey.OutboxEntry
	payloads    map[[16]byte]outboxkey.OutboxPayload
	payloadKeys map[[16]byte]outboxkey.OutboxMetaKey
	payloadHour map[[16]byte]uint64
	dedupPuts   []outboxkey.InboxDedupKey
	dedupValues [][]byte
	retiredPuts map[keyspace.Tenant]map[[16]byte]bool
	acked       map[[16]byte]bool
	removed     [][16]byte
	payloadsOut [][16]byte
	inboxOut    []outboxkey.InboxDedupKey
	// ranges are the deletions of ranges of the entry, with their indexes
	// among its mutations, and lastPut the index of the last write of each
	// key that the entry writes.
	ranges  []indexedRange
	lastPut map[string]int
}

// indexedRange is a deletion of a range, and its index among the mutations
// of its entry.
type indexedRange struct {
	i int
	r logentry.TableDeleteRange
}

// apply checks the committed entry e, and applies it to the state of the
// outbox. It returns an error when a key or a value of e cannot be decoded.
func (o *Checker) apply(e outboxEntry) error {
	for _, id := range e.dropped {
		if _, ok := o.dropped[id]; !ok {
			o.dropped[id] = e.at
		}
	}
	for _, w := range e.fences {
		tenant, err := keyspace.DecodeTenantFenceKey([]byte(w.Key))
		if err != nil {
			return err
		}
		o.fences[tenant] = append(o.fences[tenant], fenceChange{lsn: e.lsn, shard: e.shard, at: e.at, fenced: !w.Deleted})
	}
	if len(e.muts) == 0 && len(e.purges) == 0 {
		o.storedIn(e, &entryWork{})
		return nil
	}
	sh := o.shards[e.shard]
	if sh == nil {
		sh = &outboxShard{groups: map[outboxGroupID]*outboxKeys{}}
		o.shards[e.shard] = sh
	}
	extant := map[keyspace.Tenant][2][]uint64{}
	for _, p := range e.purges {
		extant[p.tenant] = [2][]uint64{sh.hoursOf(outboxPayloadKey, p.tenant), sh.hoursOf(retiredDedupKey, p.tenant)}
	}
	w := &entryWork{
		entryPuts: map[[16]byte]outboxkey.OutboxMetaKey{}, entryValues: map[[16]byte]outboxkey.OutboxEntry{},
		payloads: map[[16]byte]outboxkey.OutboxPayload{}, payloadKeys: map[[16]byte]outboxkey.OutboxMetaKey{}, payloadHour: map[[16]byte]uint64{},
		retiredPuts: map[keyspace.Tenant]map[[16]byte]bool{}, acked: map[[16]byte]bool{}, lastPut: map[string]int{},
	}
	removed := func(key string, value []byte) error { return o.removedKey(e, w, key, value) }
	for i, m := range e.muts {
		switch m := m.(type) {
		case logentry.TablePut:
			w.lastPut[string(m.Key)] = i
			if err := o.put(e, sh, w, m.Key, m.Value); err != nil {
				return err
			}
		case logentry.TableDelete:
			if kind, _ := keys.KindOf(m.Key); kind == keys.ControlState {
				o.paused = false
				continue
			}
			if err := sh.del(m.Key, removed); err != nil {
				return err
			}
		case logentry.TableDeleteRange:
			w.ranges = append(w.ranges, indexedRange{i: i, r: m})
			if err := sh.delRange(m.Lower, m.Upper, removed); err != nil {
				return err
			}
		}
	}
	o.emitted(e, w)
	o.storedIn(e, w)
	o.removedIn(e, sh, w)
	for _, p := range e.purges {
		o.checkPurge(e, sh, w, p, extant[p.tenant])
	}
	return nil
}

// put applies the write of key with value of the entry e on the shard sh.
func (o *Checker) put(e outboxEntry, sh *outboxShard, w *entryWork, key, value []byte) error {
	kind, _ := keys.KindOf(key)
	switch kind {
	case keys.ControlState:
		s, err := catalog.DecodeControlState(value)
		if err != nil {
			return err
		}
		o.paused = s.OutboxPaused
		return nil
	case keys.OutboxMeta:
		k, err := outboxkey.DecodeOutboxMetaKey(key)
		if err != nil {
			return err
		}
		switch k.Kind {
		case outboxkey.OutboxEntryKind:
			v, err := outboxkey.DecodeOutboxEntry(value)
			if err != nil {
				return err
			}
			w.entryPuts[v.EventID], w.entryValues[v.EventID] = k, v
		case outboxkey.OutboxPendingRetire:
			r, err := outboxkey.DecodeOutboxRetire(value)
			if err != nil {
				return err
			}
			if r.AckTimeMicros != e.at {
				o.add("EV-11", "the committed entry at LSN %d on %s acknowledges stores at the time %d, and its commit time is %d", e.lsn, e.shard, r.AckTimeMicros, e.at)
			}
			for _, id := range r.EventIDs {
				w.acked[id] = true
			}
		case outboxkey.OutboxSenderStats, outboxkey.OutboxGroupStats, outboxkey.OutboxSenderHourCount,
			outboxkey.OutboxShardStats, outboxkey.OutboxGroupAge, outboxkey.OutboxHourRefCount, outboxkey.OutboxDestIndex:
			// The counts and the indexes of the outbox hold no event. The
			// checks keep them only to find the keys that a purge leaves.
		}
	case keys.OutboxPayload:
		hour, g, pos, err := outboxkey.DecodeOutboxPayloadKey(key)
		if err != nil {
			return err
		}
		p, err := outboxkey.DecodeOutboxPayload(value)
		if err != nil {
			return err
		}
		w.payloads[p.EventID] = p
		w.payloadKeys[p.EventID] = outboxkey.OutboxMetaKey{Kind: outboxkey.OutboxEntryKind, Group: g, Pos: pos}
		w.payloadHour[p.EventID] = uint64(hour)
	case keys.InboxDedup:
		k, err := outboxkey.DecodeInboxDedupKey(key)
		if err != nil {
			return err
		}
		if k.Cutoff {
			c, err := outboxkey.DecodeOutboxCutoff(value)
			if err != nil {
				return err
			}
			id := outboxCutoffID{dst: k.Dst, target: k.Target, shard: k.OriginShardID}
			o.cutoffs[id] = append(o.cutoffs[id], outboxCutoffAt{at: e.at, cutoff: c})
		} else {
			w.dedupPuts = append(w.dedupPuts, k)
			w.dedupValues = append(w.dedupValues, value)
		}
	case keys.RetiredDedup:
		hour, dst, id, err := outboxkey.DecodeRetiredDedupKey(key)
		if err != nil {
			return err
		}
		if w.retiredPuts[dst] == nil {
			w.retiredPuts[dst] = map[[16]byte]bool{}
		}
		w.retiredPuts[dst][id] = true
		o.retired[string(e.shard+ids.ShardID("\x00"+string(key)))] = &outboxRetired{dst: dst, id: id, hour: uint64(hour), at: e.at}
		o.retires[id] = append(o.retires[id], int64(e.at))
	}
	return sh.put(key, value)
}

// posBefore reports whether the cutoff a is before the cutoff b.
func posBefore(a, b outboxkey.OutboxCutoff) bool {
	return a.Epoch < b.Epoch || a.Epoch == b.Epoch && a.LSN < b.LSN
}

// removedKey takes the live key with value that the entry e deleted.
func (o *Checker) removedKey(e outboxEntry, w *entryWork, key string, value []byte) error {
	kind, _ := keys.KindOf([]byte(key))
	switch kind {
	case keys.OutboxMeta:
		k, err := outboxkey.DecodeOutboxMetaKey([]byte(key))
		if err != nil {
			return err
		}
		if k.Kind == outboxkey.OutboxEntryKind {
			v, err := outboxkey.DecodeOutboxEntry(value)
			if err != nil {
				return err
			}
			w.removed = append(w.removed, v.EventID)
		}
	case keys.OutboxPayload:
		p, err := outboxkey.DecodeOutboxPayload(value)
		if err != nil {
			return err
		}
		w.payloadsOut = append(w.payloadsOut, p.EventID)
	case keys.InboxDedup:
		k, err := outboxkey.DecodeInboxDedupKey([]byte(key))
		if err != nil {
			return err
		}
		if !k.Cutoff {
			w.inboxOut = append(w.inboxOut, k)
		}
	case keys.RetiredDedup:
		if r := o.retired[string(e.shard+ids.ShardID("\x00"+key))]; r != nil {
			r.gone = int64(e.at)
			r.purged = slices.ContainsFunc(e.purges, func(p outboxPurge) bool { return p.tenant == r.dst })
		}
	}
	return nil
}

// emitted checks the events that the entry e emitted, and adds them.
func (o *Checker) emitted(e outboxEntry, w *entryWork) {
	ids := slices.SortedFunc(maps.Keys(w.entryPuts), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) })
	for id := range w.payloads {
		if _, ok := w.entryPuts[id]; !ok {
			o.add("EV-11", "the committed entry at LSN %d on %s writes the payload of the event %x, and not its key in the order of its group", e.lsn, e.shard, id)
		}
	}
	for _, id := range ids {
		k, v := w.entryPuts[id], w.entryValues[id]
		p, ok := w.payloads[id]
		if !ok {
			o.add("EV-11", "the committed entry at LSN %d on %s writes the key of the event %x in the order of its group, and not its payload", e.lsn, e.shard, id)
			continue
		}
		pk := w.payloadKeys[id]
		switch {
		case pk.Group != k.Group || pk.Pos != k.Pos || w.payloadHour[id] != uint64(v.EmitHour):
			o.add("EV-11", "the committed entry at LSN %d on %s writes the payload of the event %x at the hour %d, the group %+v, and the position %+v, and its key in the order of its group at the hour %d, the group %+v, and the position %+v", e.lsn, e.shard, id, w.payloadHour[id], pk.Group, pk.Pos, v.EmitHour, k.Group, k.Pos)
		case p.EmittedAtMicros != e.at || v.EmittedAtMicros != e.at:
			o.add("EV-11", "the committed entry at LSN %d on %s emits the event %x with the emitted_at %d and %d, and its commit time is %d", e.lsn, e.shard, id, p.EmittedAtMicros, v.EmittedAtMicros, e.at)
		case p.OriginShardID != e.shard:
			o.add("EV-11", "the committed entry at LSN %d on %s emits the event %x with the shard %q", e.lsn, e.shard, id, p.OriginShardID)
		}
		if old, ok := o.events[id]; ok {
			o.add("EV-1", "the committed entries at LSN %d on %s and at LSN %d on %s both emit the event %x", old.lsn, old.shard, e.lsn, e.shard, id)
			continue
		}
		o.events[id] = &outboxEvent{id: id, g: k.Group, pos: k.Pos, shard: e.shard, lsn: e.lsn, emittedAt: e.at, hour: uint64(v.EmitHour), causedBy: p.CausedBy, whilePaused: o.paused}
	}
}

// storedIn checks the stores of the entry e, and adds them, and keeps its
// appends for checkAppends. It decodes the appends only of an entry that
// writes an inbox_dedup key.
func (o *Checker) storedIn(e outboxEntry, w *entryWork) {
	recorded := map[[16]byte]bool{}
	for _, k := range w.dedupPuts {
		recorded[k.EventID] = true
	}
	if len(e.appends) > 0 {
		o.appends = append(o.appends, outboxAppends{lsn: e.lsn, shard: e.shard, appends: e.appends, recorded: recorded})
	}
	if len(w.dedupPuts) == 0 {
		return
	}
	appended := map[[16]byte]logentry.StreamEvent{}
	streamOf := map[[16]byte]logentry.StreamID{}
	order := map[[16]byte]int{}
	for _, a := range e.appends {
		for _, data := range a.Events {
			// checkAppends reports an event that does not decode.
			ev, err := logentry.DecodeStreamEvent(data)
			if err != nil {
				continue
			}
			if _, ok := appended[ev.EventID]; !ok {
				order[ev.EventID] = len(order)
				appended[ev.EventID], streamOf[ev.EventID] = ev, a.Stream
			}
		}
	}
	type put struct {
		k     outboxkey.InboxDedupKey
		value []byte
	}
	puts := make([]put, len(w.dedupPuts))
	for i, k := range w.dedupPuts {
		puts[i] = put{k, w.dedupValues[i]}
	}
	// The stores of one entry take their order from the order of their
	// events in the target, which gives their sequence numbers.
	slices.SortStableFunc(puts, func(a, b put) int {
		ia, oka := order[a.k.EventID]
		ib, okb := order[b.k.EventID]
		switch {
		case oka && okb:
			return cmp.Compare(ia, ib)
		case oka:
			return -1
		case okb:
			return 1
		}
		return 0
	})
	for _, p := range puts {
		k, id := p.k, p.k.EventID
		at, err := outboxkey.DecodeDedupCommittedAt(p.value)
		switch {
		case err != nil:
			o.add("EV-11", "the committed entry at LSN %d on %s records the store of the event %x with a value that does not decode: %v", e.lsn, e.shard, id, err)
		case at != e.at:
			o.add("EV-11", "the committed entry at LSN %d on %s records the store of the event %x at the time %d, and its commit time is %d", e.lsn, e.shard, id, at, e.at)
		}
		ev, ok := appended[id]
		if !ok {
			o.add("EV-11", "the committed entry at LSN %d on %s records the store of the event %x, and appends no such event", e.lsn, e.shard, id)
			continue
		}
		if o.paused {
			o.add("EV-11", "the committed entry at LSN %d on %s stores the event %x while PAUSE OUTBOX holds the outbox", e.lsn, e.shard, id)
		}
		if k.Dst.HasTenant() && o.fencedAt(k.Dst, e.shard, e.lsn, e.at) {
			o.add("TN-4", "the committed entry at LSN %d on %s stores the event %x for the receiver %s, which is fenced", e.lsn, e.shard, id, tenantText(k.Dst))
		}
		seen := o.stored[k.Dst]
		if seen == nil {
			seen = map[[16]byte]bool{}
			o.stored[k.Dst] = seen
		}
		if seen[id] {
			o.add("EV-11", "the committed entry at LSN %d on %s stores the event %x for the receiver %s, which stored it before with no PURGE TENANT of the receiver between", e.lsn, e.shard, id, tenantText(k.Dst))
		}
		seen[id] = true
		o.stores = append(o.stores, outboxStore{lsn: e.lsn, shard: e.shard, at: e.at, dst: k.Dst, event: ev, stream: streamOf[id], resets: o.resets[k.Dst]})
	}
}

// removedIn checks what the entry e removed from the outbox of the shard
// sh: the events, their payloads, and the records of the stores.
func (o *Checker) removedIn(e outboxEntry, sh *outboxShard, w *entryWork) {
	for _, id := range w.removed {
		ev := o.events[id]
		if ev == nil || ev.removal != nil {
			continue
		}
		r := &outboxRemoval{lsn: e.lsn, at: e.at, acked: w.acked[id]}
		for _, p := range e.purges {
			if p.tenant == ev.g.Src {
				r.purge = &p
			}
		}
		ev.removal = r
	}
	for _, id := range w.payloadsOut {
		ev := o.events[id]
		if ev == nil {
			continue
		}
		ev.payloadGone = int64(e.at)
		key, err := outboxkey.OutboxEntryKey(ev.g, ev.pos)
		if err == nil && sh.has(key) {
			o.add("EV-11", "the committed entry at LSN %d on %s deletes the payload of the event %x, which the outbox of the sender still holds", e.lsn, e.shard, id)
		}
	}
	for _, k := range w.inboxOut {
		purged := slices.ContainsFunc(e.purges, func(p outboxPurge) bool { return p.tenant == k.Dst })
		if !purged && !w.retiredPuts[k.Dst][k.EventID] {
			o.add("EV-11", "the committed entry at LSN %d on %s deletes the record of the store of the event %x by the receiver %s, and neither retires it nor purges the receiver", e.lsn, e.shard, k.EventID, tenantText(k.Dst))
		}
	}
	for _, p := range e.purges {
		delete(o.stored, p.tenant)
		o.resets[p.tenant]++
		o.purged[p.tenant] = append(o.purged[p.tenant], outboxPurgeAt{outboxPurge: p, shard: e.shard, lsn: e.lsn, at: e.at})
	}
}

// checkPurge checks the PURGE TENANT p of the entry e on the shard sh, which
// held the outbox_payload keys and the retired_dedup keys of the tenant in
// the hours of extant before the entry. The keys that the entry writes
// after the last range of the last purge are of later statements of its
// transaction, and stay.
func (o *Checker) checkPurge(e outboxEntry, sh *outboxShard, w *entryWork, p outboxPurge, extant [2][]uint64) {
	who := tenantText(p.tenant)
	required := map[string]func() (keyspace.Span, error){
		"the sender keys of outbox_meta": func() (keyspace.Span, error) { return outboxkey.OutboxSenderMetaSpan(p.tenant.Scope()) },
		"the keys of inbox_dedup":        func() (keyspace.Span, error) { return outboxkey.InboxDedupSpan(p.tenant.Scope()) },
	}
	for _, h := range extant[0] {
		required[fmt.Sprintf("the keys of outbox_payload of the hour %d", h)] = func() (keyspace.Span, error) { return outboxkey.OutboxPayloadSpan(h, p.tenant.Scope()) }
	}
	for _, h := range extant[1] {
		required[fmt.Sprintf("the keys of retired_dedup of the hour %d", h)] = func() (keyspace.Span, error) { return outboxkey.RetiredDedupSpan(h, p.tenant.Scope()) }
	}
	// purgeAt is the last of the indexes of the last range that deletes each
	// required range, as one entry can purge a tenant twice, or past the last
	// mutation when the entry deletes none, so that no key stays.
	purgeAt, found := len(e.muts), false
	for _, name := range slices.Sorted(maps.Keys(required)) {
		span, err := required[name]()
		if err != nil {
			o.add("TN-2", "the PURGE TENANT of %s at LSN %d on %s: the range of %s: %v", who, e.lsn, e.shard, name, err)
			continue
		}
		i := len(w.ranges) - 1
		for i >= 0 && (bytes.Compare(w.ranges[i].r.Lower, span.Start) > 0 || bytes.Compare(span.End, w.ranges[i].r.Upper) > 0) {
			i--
		}
		if i < 0 {
			o.add("TN-2", "the PURGE TENANT of %s at LSN %d on %s deletes no range of %s", who, e.lsn, e.shard, name)
			continue
		}
		if !found || w.ranges[i].i > purgeAt {
			purgeAt, found = w.ranges[i].i, true
		}
	}
	stays := func(key string) bool {
		i, ok := w.lastPut[key]
		return ok && i > purgeAt
	}
	var left []string
	for _, kind := range []outboxKeyKind{outboxMetaKey, outboxPayloadKey, inboxDedupKey, retiredDedupKey} {
		for _, key := range sh.tenantKeys(kind, p.tenant) {
			if !stays(key) {
				left = append(left, key)
			}
		}
	}
	for _, key := range sh.tenantKeys(outboxMetaKey, keyspace.NoTenant()) {
		k, err := outboxkey.DecodeOutboxMetaKey([]byte(key))
		if err == nil && (k.Kind == outboxkey.OutboxGroupAge || k.Kind == outboxkey.OutboxDestIndex) && k.Group.Src == p.tenant && !stays(key) {
			left = append(left, key)
		}
	}
	if len(left) > 0 {
		o.add("TN-2", "after the PURGE TENANT of %s at LSN %d on %s, the shard holds %d keys of the outbox of the tenant, such as %x", who, e.lsn, e.shard, len(left), left[0])
	}
}

// checkAppends checks that each entry that appends an emitted event appends
// it once and records its store. It reads nothing when the run emitted no
// event and the entry records no store.
func (o *Checker) checkAppends() {
	for _, e := range o.appends {
		if len(o.events) == 0 && len(e.recorded) == 0 {
			continue
		}
		seen := map[[16]byte]bool{}
		for _, a := range e.appends {
			for _, data := range a.Events {
				ev, err := logentry.DecodeStreamEvent(data)
				if err != nil {
					o.add("EV-11", "the committed entry at LSN %d on %s appends to the stream %d an event that does not decode: %v", e.lsn, e.shard, a.Stream, err)
					continue
				}
				id := ev.EventID
				emitted := o.events[id] != nil
				switch {
				case seen[id]:
					if emitted || e.recorded[id] {
						o.add("EV-11", "the committed entry at LSN %d on %s appends the event %x of EMIT ASYNC INTO twice", e.lsn, e.shard, id)
					}
				case emitted && !e.recorded[id]:
					o.add("EV-11", "the committed entry at LSN %d on %s appends the event %x of EMIT ASYNC INTO to the stream %d, and records no store of it", e.lsn, e.shard, id, a.Stream)
				}
				seen[id] = true
			}
		}
	}
}

// finish runs the checks that need the senders and the receivers of the
// events, after the last entry, and returns the violations.
func (o *Checker) finish() []history.Violation {
	o.checkAppends()
	storesOf := map[[16]byte][]outboxStore{}
	type groupAt struct {
		g      outboxkey.OutboxGroup
		resets int
	}
	last := map[groupAt]outboxkey.OutboxPos{}
	for _, s := range o.stores {
		id := s.event.EventID
		storesOf[id] = append(storesOf[id], s)
		ev := o.events[id]
		if ev == nil {
			o.add("EV-11", "the committed entry at LSN %d on %s stores the event %x, which no committed entry emitted", s.lsn, s.shard, id)
			continue
		}
		o.checkStore(s, ev)
		at := groupAt{g: ev.g, resets: s.resets}
		if prev, ok := last[at]; ok && !posLess(prev, ev.pos) {
			o.add("EV-11", "the committed entry at LSN %d on %s stores the event %x at the position %+v of its group %+v after the event at the position %+v", s.lsn, s.shard, id, ev.pos, ev.g, prev)
		}
		last[at] = ev.pos
	}
	events := slices.SortedFunc(maps.Values(o.events), func(a, b *outboxEvent) int {
		return cmp.Or(cmp.Compare(a.lsn, b.lsn), bytes.Compare(a.id[:], b.id[:]))
	})
	for _, ev := range events {
		o.checkRemoval(ev, storesOf[ev.id])
	}
	o.checkRetired()
	if o.settled > 0 {
		o.checkSweeps(events)
	}
	return o.violations
}

// posLess reports whether the position a is before the position b.
func posLess(a, b outboxkey.OutboxPos) bool {
	return cmp.Or(cmp.Compare(a.OriginShardMapEpoch, b.OriginShardMapEpoch), cmp.Compare(a.SourceLSN, b.SourceLSN), cmp.Compare(a.EmitOrdinal, b.EmitOrdinal)) < 0
}

// checkStore checks the store s of the event ev.
func (o *Checker) checkStore(s outboxStore, ev *outboxEvent) {
	got := s.event
	where := fmt.Sprintf("the committed entry at LSN %d on %s stores the event %x", s.lsn, s.shard, ev.id)
	switch {
	case ids.EpochMicros(got.EmittedAt) != ev.emittedAt:
		o.add("EV-11", "%s with the emitted_at %d, and its emit has %d", where, got.EmittedAt, ev.emittedAt)
	case !slices.Equal(got.CausedBy, ev.causedBy):
		o.add("EV-11", "%s with the caused_by %x, and its emit has %x", where, got.CausedBy, ev.causedBy)
	case ids.EpochMicros(got.VisibleAt) != s.at:
		o.add("EV-11", "%s with the visible_at %d, and the commit time of the store is %d", where, got.VisibleAt, s.at)
	case s.at <= ev.emittedAt:
		o.add("EV-11", "%s at the commit time %d, which is not after its emitted_at %d", where, s.at, ev.emittedAt)
	case ids.ObjectID(uint64(s.stream)) != ev.g.Target:
		o.add("EV-11", "%s in the stream %d, and its target is %d", where, s.stream, ev.g.Target)
	case s.dst != ev.g.Dst || got.HasTenant != ev.g.Dst.HasTenant() || got.HasTenant && (ids.TenantTypeID(got.TenantTypeID) != ev.g.Dst.TypeID() || got.Tenant != idOf(ev.g.Dst)):
		o.add("EV-11", "%s for the receiver %s with the tenant %d/%q, and its receiver is %s", where, tenantText(s.dst), got.TenantTypeID, got.Tenant, tenantText(ev.g.Dst))
	}
	if ev.g.Src.HasTenant() && o.fencedThrough(ev.g.Src, ev.shard, ev.lsn, int64(ev.emittedAt), int64(s.at)) {
		o.add("TN-4", "%s of the sender %s, which was fenced from its emit at %d up to the store at %d", where, tenantText(ev.g.Src), ev.emittedAt, s.at)
	}
	// A purge of the entry of the emit comes after the emit when it removed
	// the event, and before it otherwise.
	removedAtEmit := ev.removal != nil && ev.removal.lsn == ev.lsn && ev.removal.purge != nil
	for _, p := range o.purged[ev.g.Src] {
		if p.shard == ev.shard && (p.lsn > ev.lsn || p.lsn == ev.lsn && removedAtEmit) && p.at < s.at {
			o.add("TN-2", "%s at %d of the sender %s, emitted before the PURGE TENANT at LSN %d at %d", where, s.at, tenantText(ev.g.Src), p.lsn, p.at)
		}
	}
}

// checkRemoval checks the removal of the event ev from the outbox of its
// sender, whose stores are stores.
func (o *Checker) checkRemoval(ev *outboxEvent, stores []outboxStore) {
	r := ev.removal
	if r == nil {
		return
	}
	where := fmt.Sprintf("the committed entry at LSN %d on %s removes the event %x of the group %+v", r.lsn, ev.shard, ev.id, ev.g)
	if r.purge != nil && !r.purge.force {
		switch {
		case len(stores) == 0:
			o.add("TN-2", "%s in a PURGE TENANT without FORCE of the sender, and no receiver stored it", where)
			return
		case !r.acked:
			o.add("TN-2", "%s in a PURGE TENANT without FORCE of the sender, which did not acknowledge its store", where)
			return
		}
	}
	if len(stores) > 0 {
		if r.acked {
			for _, s := range stores {
				if r.at <= s.at {
					o.add("EV-11", "%s at the commit time %d, which is not after its store at LSN %d at %d", where, r.at, s.lsn, s.at)
				}
			}
		} else if !o.discarded(ev) {
			o.add("EV-11", "%s, which a receiver stored, with no ack of the store, and no PURGE TENANT FORCE of the sender, DROP OUTBOX, or drop of the target discarded it", where)
		}
		return
	}
	if o.discarded(ev) {
		return
	}
	if r.acked {
		o.add("EV-11", "%s as stored, and no receiver stored it, and no PURGE TENANT FORCE of the sender, DROP OUTBOX, or drop of the target discarded it", where)
		return
	}
	o.add("EV-11", "%s, which no receiver stored, and no PURGE TENANT FORCE of the sender, DROP OUTBOX, or drop of the target discarded: the event is lost", where)
}

// discarded reports whether the removal of the event ev discards it: by a
// PURGE TENANT FORCE of its sender, a cutoff or a request of DROP OUTBOX, or
// the drop of its target.
func (o *Checker) discarded(ev *outboxEvent) bool {
	r := ev.removal
	return r.purge != nil && r.purge.force || o.cutOff(ev) || o.droppedOut(ev) || o.discardedByTarget(ev)
}

// discardedByTarget reports whether the drop of the target of the event ev
// explains its removal. The sender may commit the discard before the entry
// of Meta that drops the target in the commit order, as the catalog of the
// sender is older, and not before its commit time.
func (o *Checker) discardedByTarget(ev *outboxEvent) bool {
	at, ok := o.dropped[ev.g.Target]
	return ok && at <= ev.removal.at
}

// cutOff reports whether a cutoff of DROP OUTBOX TO that the receiver
// recorded before the removal of the event ev drops it.
func (o *Checker) cutOff(ev *outboxEvent) bool {
	pos := outboxkey.OutboxCutoff{Epoch: ev.pos.OriginShardMapEpoch, LSN: ev.pos.SourceLSN}
	for _, target := range []uint64{uint64(ev.g.Target), 0} {
		for _, c := range o.cutoffs[outboxCutoffID{dst: ev.g.Dst, target: ids.ObjectID(target), shard: ev.shard}] {
			if c.at <= ev.removal.at && !posBefore(c.cutoff, pos) {
				return true
			}
		}
	}
	return false
}

// droppedOut reports whether a DROP OUTBOX of the run drops the event ev,
// which its sender removed while the request ran.
func (o *Checker) droppedOut(ev *outboxEvent) bool {
	return slices.ContainsFunc(o.drops, func(d Drop) bool {
		party := ev.g.Src
		if d.to {
			party = ev.g.Dst
		}
		return party == d.tenant && (d.target == 0 || d.target == ev.g.Target) && ids.EpochMicros(d.start) <= ev.removal.at && (d.end == 0 || ev.removal.at <= ids.EpochMicros(d.end))
	})
}

// checkRetired checks the retirements of the records of the stores, and the
// deletions of the retired records: a retirement comes after the ack of its
// event, and a deletion that is not a PURGE TENANT two hours after it.
func (o *Checker) checkRetired() {
	for _, id := range slices.SortedFunc(maps.Keys(o.retires), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		ev := o.events[id]
		for _, at := range o.retires[id] {
			if ev == nil || ev.removal == nil || !ev.removal.acked || ev.removal.at > ids.EpochMicros(at) {
				o.add("EV-11", "a committed entry at %d retires the record of the store of the event %x before its sender acknowledged the store", at, id)
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(o.retired)) {
		r := o.retired[key]
		if r.gone == 0 || r.purged {
			continue
		}
		ev := o.events[r.id]
		if ev == nil || ev.removal == nil || ids.EpochMicros(r.gone) < ev.removal.at+retiredHoldMicros {
			o.add("EV-11", "a committed entry at %d deletes the retired record of the store of the event %x by %s before two hours after the ack of the store", r.gone, r.id, tenantText(r.dst))
		}
	}
}

// checkSweeps checks that the sweeps of the hours deleted the payloads of
// the removed events and the retired records by the time settled.
func (o *Checker) checkSweeps(events []*outboxEvent) {
	type hourOf struct {
		shard ids.ShardID
		hour  uint64
	}
	done := map[hourOf]ids.EpochMicros{}
	open := map[hourOf]bool{}
	for _, ev := range events {
		h := hourOf{ev.shard, ev.hour}
		if ev.removal == nil {
			open[h] = true
			continue
		}
		done[h] = max(done[h], ev.removal.at)
	}
	late := func(gone, due ids.EpochMicros) bool {
		return due <= ids.EpochMicros(o.settled) && (gone == 0 || gone > ids.EpochMicros(o.settled))
	}
	for _, ev := range events {
		if ev.removal == nil {
			continue
		}
		end := ids.EpochMicros(int64(ev.hour+1) * outboxkey.MicrosPerHour)
		h := hourOf{ev.shard, ev.hour}
		due := max(ev.removal.at, end+partialSweepMicros)
		if !open[h] {
			due = max(done[h], end)
		}
		if late(ids.EpochMicros(ev.payloadGone), due) {
			o.add("SE-8", "the payload of the event %x of the hour %d on %s, removed at %d, is not deleted by %d, after its sweep was due at %d", ev.id, ev.hour, ev.shard, ev.removal.at, o.settled, due)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(o.retired)) {
		r := o.retired[key]
		due := ids.EpochMicros(int64(r.hour+1)*outboxkey.MicrosPerHour + retiredHoldMicros)
		if late(ids.EpochMicros(r.gone), due) {
			o.add("SE-8", "the retired record of the store of the event %x by %s of the hour %d is not deleted by %d, after its sweep was due at %d", r.id, tenantText(r.dst), r.hour, o.settled, due)
		}
	}
}

// idOf returns the tenant ID of t, or "" for no tenant.
func idOf(t keyspace.Tenant) string {
	id, _ := t.ID()
	return id
}

// tenantText returns t as the messages of the checks name it.
func tenantText(t keyspace.Tenant) string {
	if !t.HasTenant() {
		return "no tenant"
	}
	return fmt.Sprintf("%d/%q", t.TypeID(), idOf(t))
}

// ApplyChanges carries the borrowed slices from one decoded entry that
// Checker.Apply inspects.
type ApplyChanges struct {
	Outbox         []logentry.Mutation
	Fences         []checkcore.FenceWrite
	Events         []logentry.Mutation
	DroppedObjects []catalog.ObjectID
}

var outboxKinds = []keys.Kind{keys.OutboxMeta, keys.OutboxPayload, keys.InboxDedup, keys.RetiredDedup}

// IsOutboxKey reports whether key is an outbox event key or operational control
// state key.
func IsOutboxKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (slices.Contains(outboxKinds, k) || k == keys.ControlState)
}

// IsOutboxRange reports whether r deletes any outbox key range.
func IsOutboxRange(r logentry.TableDeleteRange) bool {
	for _, k := range outboxKinds {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}
