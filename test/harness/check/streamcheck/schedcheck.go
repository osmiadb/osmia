package streamcheck

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The checks of the scheduled events run with the checks of the Streams
// (streamcheck.go), on the history and the committed entries of a run on a
// server. An event is scheduled from the entry that puts its key of the
// scheduled index by event ID up to the entry that deletes the key: the
// entry that makes it visible, which puts its key of the index by sequence
// number, a CANCEL, a TRUNCATE STREAM, a PURGE TENANT, or the DROP STREAM of
// its Stream, whose entry on Meta deletes the definition of the Stream. The
// entries of the Data Shards that delete the events of a dropped Stream
// come with their catalog, and the commit order puts them after the entry
// on Meta.
//
//   - EV-5: the entry that makes an event visible has a leader time at or
//     after the visible_at of the event, and the visible_at of an event is
//     not before the time of its VISIBLE AT, or its commit time plus the
//     period of its VISIBLE AFTER. A read of a Stream returns only events
//     that became visible. A CANCEL that commits names an event that is
//     scheduled before its entry, or that its batch emitted and that is not
//     visible at its commit, and its entry deletes the event from the
//     scheduled index; an event that a CANCEL canceled never becomes
//     visible. A CANCEL NAMED deletes the scheduled event of its name, of
//     its target and of the tenant of its batch. A CANCEL whose receipt
//     names an event that became visible,
//     that a CANCEL canceled, or that an entry deleted, does not commit. At
//     each committed entry, at most one scheduled event of a Stream and a
//     tenant, or of a Stream and no tenant, has a name, and an EMIT with a
//     name that a scheduled event holds emits no event. A receipt that a
//     commit or a read gives names its event. An entry without a batch
//     writes the key of a scheduled event again only for a lone Extend of
//     its receipt, which moves its visible_at to the leader time of the entry
//     plus the period of its VISIBLE AFTER, and each lone Extend that
//     succeeded extended its event in a committed entry.
//   - TX-2: an event whose visible_at is after its commit time is scheduled
//     by its entry, and the others are visible at it; an entry without a
//     batch deletes a scheduled event only to make it visible. A read of
//     the scheduled events returns only scheduled events of committed
//     entries, and no event that the entry of a batch removed from the
//     scheduled index at or before the commit of a batch that succeeded
//     before the read started. A read in a life without load returns each
//     event that the scheduled index holds through that life, and only
//     events that it held during it.
//   - TN-1 and TN-2: as for the reads of the visible events.

// nameScope is a name of an event in a Stream, for a tenant or for no
// tenant.
type nameScope struct {
	stream    logentry.StreamID
	hasTenant bool
	tenant    string
	name      string
}

// nameOf returns the name of the event ce.
func nameOf(ce *committedEvent) nameScope {
	return nameScope{stream: ce.stream, hasTenant: ce.event.HasTenant, tenant: ce.event.Tenant, name: ce.event.Name.Raw()}
}

// putSchedKey applies the write m of the entry at lsn of operation i on the
// shard when it is a key of the scheduled index by event ID: it schedules
// the event of the key.
func (sc *Checker) putSchedKey(env Env, lsn logentry.LSN, i int, shard ids.ShardID, m logentry.TablePut, touched map[heldScope]bool, names map[nameScope]bool) {
	stream, _, id, err := streamkey.DecodeStreamSchedByIDKey(m.Key)
	if err != nil {
		return
	}
	v, err := streamkey.DecodeStreamScheduled(m.Value)
	if err != nil {
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes the key %x of the scheduled index by event ID with a value that does not decode: %v", lsn, m.Key, err)
		return
	}
	ce := sc.byID[id]
	switch {
	case ce == nil || ce.stream != logentry.StreamID(stream) || ce.shard != shard:
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d writes the key %x of the scheduled index by event ID, which names no event that an entry appended to stream %d of the shard %q", lsn, m.Key, stream, shard)
		return
	case ce.schedAt != 0 && ce.unschedAt == 0 && i < 0 && sc.extended[id] < sc.extends[id]+sc.unknownExtends[id]:
		sc.checkExtended(env, lsn, ce, v)
		return
	case ce.schedAt != 0:
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d schedules the event %s, which the entry at LSN %d already scheduled", lsn, ce.tag(), ce.schedAt)
		return
	case uint64(v.Pos) != ce.pos || uint64(v.Seq) != ce.event.Seq || v.EmittedAt != ids.EpochMicros(ce.event.EmittedAt) || v.VisibleAt != ids.EpochMicros(ce.event.VisibleAt) ||
		v.Name != optionalOf(ce.event.HasName, ce.event.Name.Raw()):
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d schedules the event %s with another position, sequence number, time, or name than the event has", lsn, ce.tag())
	case ce.event.VisibleAt <= ce.event.EmittedAt:
		env.Findings.AddViolation("TX-2", "the committed entry at LSN %d schedules the event %s, whose visible_at %d is not after its commit time %d", lsn, ce.tag(), ce.event.VisibleAt, ce.event.EmittedAt)
	}
	if sc.sched[shard] == nil {
		sc.sched[shard] = map[string]*committedEvent{}
	}
	sc.sched[shard][string(m.Key)] = ce
	ce.schedAt, ce.sched = lsn, v
	sc.recount(ce, touched)
	if ce.event.HasName {
		n := nameOf(ce)
		if sc.named[n] == nil {
			sc.named[n] = map[*committedEvent]bool{}
		}
		sc.named[n][ce] = true
		names[n] = true
	}
}

// ReadExtends reads the lone extensions with Extend of the scheduled events
// of the record of the Consumers: those that succeeded, and those whose
// outcome is unknown.
func (sc *Checker) ReadExtends(consumes []history.ConsumeRecord) {
	sc.extends, sc.unknownExtends, sc.extended = map[[16]byte]int{}, map[[16]byte]int{}, map[[16]byte]int{}
	for _, rc := range consumes {
		if rc.Kind != history.ConsumeSettle || rc.Settle == nil {
			continue
		}
		for k, a := range rc.Settle.Actions {
			r, err := streamkey.DecodeReceipt(a.Receipt)
			if a.Action != history.SettleExtendScheduled || err != nil {
				continue
			}
			switch {
			case rc.Settle.Outcome == history.Unknown:
				sc.unknownExtends[r.EventID]++
			case rc.Settle.Outcome == history.OK && k < len(rc.Settle.Reasons) && rc.Settle.Reasons[k] == "":
				sc.extends[r.EventID]++
			}
		}
	}
}

// checkExtended checks EV-5 on the entry at lsn, without a batch, that
// writes the key of the scheduled event ce again with the value v, which
// a lone Extend explains: the event stays as it was, with its receipt, and
// its visible_at moves to the leader time of the entry plus the period of
// its VISIBLE AFTER, which is not before the visible_at that it had.
func (sc *Checker) checkExtended(env Env, lsn logentry.LSN, ce *committedEvent, v streamkey.StreamScheduled) {
	sc.extended[ce.event.EventID]++
	old := ce.sched
	period := ce.event.VisibleAt - ce.event.EmittedAt
	want := env.History.LeaderTime[lsn].UnixMicro() + period
	switch {
	case v.Pos != old.Pos || v.Seq != old.Seq || v.EmittedAt != old.EmittedAt || v.Name != old.Name || v.Token != old.Token:
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d extends the scheduled event %s with another position, sequence number, time, name, or receipt than the event has", lsn, ce.tag())
	case v.VisibleAt < old.VisibleAt:
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d extends the scheduled event %s to the visible_at %d, before its visible_at %d", lsn, ce.tag(), v.VisibleAt, old.VisibleAt)
	case v.VisibleAt != ids.EpochMicros(want):
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d extends the scheduled event %s to the visible_at %d, and its leader time plus the period %d of its VISIBLE AFTER is %d", lsn, ce.tag(), v.VisibleAt, period, want)
	}
	ce.sched, ce.extensions = v, append(ce.extensions, int64(v.VisibleAt))
}

// checkExtends checks EV-5 after every commit: each lone Extend of a
// scheduled event that succeeded extended it in a committed entry.
// CheckExtends checks EV-5 that each succeeded lone extension extended its scheduled event.
func (sc *Checker) CheckExtends(env Env) {
	for _, id := range slices.SortedFunc(maps.Keys(sc.extends), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		if sc.extended[id] < sc.extends[id] {
			env.Findings.AddViolation("EV-5", "%d lone extensions with Extend of the scheduled event %s succeeded, and %d committed entries extended it", sc.extends[id], sc.eventTagOf(id), sc.extended[id])
		}
	}
}

// unschedule removes the event ce of the key key from the scheduled index at
// the entry at lsn of operation i.
func (sc *Checker) unschedule(ce *committedEvent, key string, lsn logentry.LSN, i int, touched map[heldScope]bool, names map[nameScope]bool) {
	delete(sc.sched[ce.shard], key)
	ce.unschedAt, ce.unschedBy = lsn, i
	sc.recount(ce, touched)
	if ce.event.HasName {
		names[nameOf(ce)] = true
	}
}

// checkVisibleAt checks EV-5 on the event ce that the entry at lsn makes
// visible: the leader time of the entry is not before its visible_at, and no
// CANCEL canceled it before. An entry without a batch makes an event visible
// only when it deletes it from the scheduled index.
func (sc *Checker) checkVisibleAt(env Env, lsn logentry.LSN, ce *committedEvent) {
	vis := ce.visibleAt()
	if at, ok := env.History.LeaderTime[lsn]; ok && at.UnixMicro() < vis {
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d, with the leader time %d, makes the event %s visible before its visible_at %d", lsn, at.UnixMicro(), ce.tag(), vis)
	}
	if ce.canceledAt != 0 {
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d makes the event %s visible, which the CANCEL of operation %d canceled at LSN %d", lsn, ce.tag(), env.History.Ops[ce.canceledBy].ID, ce.canceledAt)
	}
}

// dropStreams removes the events of each Stream whose definition the entry
// at lsn of operation i deletes: of every shard, from both indexes.
func (sc *Checker) dropStreams(env Env, lsn logentry.LSN, i int, ch ApplyChanges, touched map[heldScope]bool, names map[nameScope]bool) {
	for _, id := range ch.DroppedObjects {
		stream := logentry.StreamID(id)
		if _, ok := sc.names[stream]; !ok {
			continue
		}
		for _, shard := range slices.Sorted(maps.Keys(sc.held)) {
			for _, key := range slices.Sorted(maps.Keys(sc.held[shard])) {
				if ce := sc.held[shard][key]; ce.stream == stream {
					sc.release(ce, key, lsn, i, touched)
				}
			}
		}
		for _, shard := range slices.Sorted(maps.Keys(sc.sched)) {
			for _, key := range slices.Sorted(maps.Keys(sc.sched[shard])) {
				if ce := sc.sched[shard][key]; ce.stream == stream {
					sc.unschedule(ce, key, lsn, i, touched, names)
				}
			}
		}
	}
}

// checkNames checks EV-5 on the names that the entry at lsn changed: at most
// one scheduled event of a Stream and a tenant has the name.
func (sc *Checker) checkNames(env Env, lsn logentry.LSN, names map[nameScope]bool) {
	for _, n := range slices.SortedFunc(maps.Keys(names), func(a, b nameScope) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) }) {
		var held []*committedEvent
		for ce := range sc.named[n] {
			if ce.unschedAt == 0 {
				held = append(held, ce)
			}
		}
		if len(held) > 1 {
			slices.SortFunc(held, func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) })
			env.Findings.AddViolation("EV-5", "after the committed entry at LSN %d, %d scheduled events of the Stream %s %s have one name, such as the events %s and %s", lsn, len(held), sc.names[n.stream], checkcore.DescribeTenant(n.hasTenant, n.tenant), held[0].tag(), held[1].tag())
		}
	}
}

// nameScopeOf returns the name of the event w of the batch of operation i,
// in the Stream of that name before the entry at lsn. ok is false when no
// Stream has the name then.
func (sc *Checker) nameScopeOf(env Env, i int, w wantEvent) (nameScope, bool) {
	id, ok := sc.ids[w.Stream]
	tn, hasTn := env.History.Ops[i].Request.Tenant.Get()
	return nameScope{stream: id, hasTenant: hasTn, tenant: tn, name: w.Name}, ok
}

// heldBy returns the scheduled event of the name n at the LSN at, or nil.
func (sc *Checker) heldBy(n nameScope, at logentry.LSN) *committedEvent {
	for _, ce := range slices.SortedFunc(maps.Keys(sc.named[n]), func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) }) {
		if ce.scheduledAtLSN(at) {
			return ce
		}
	}
	return nil
}

// nameHeldFor reports whether a scheduled event held the name of the event
// w, which the batch of operation i emits with ON CONFLICT IGNORE, when the
// batch decided it: at some LSN from the last commit of a batch on the shard
// of the entry at lsn up to the LSN before it. A run alone decides on the
// state before the entries that make the scheduled events of its Streams
// visible, which come before its own entry.
func (sc *Checker) nameHeldFor(env Env, lsn logentry.LSN, i int, w wantEvent) bool {
	n, ok := sc.nameScopeOf(env, i, w)
	if !ok || !w.HasName {
		return false
	}
	from := sc.lastBatchBefore(env, lsn)
	for at := lsn - 1; at >= from && at > 0; at-- {
		if sc.heldBy(n, at) != nil {
			return true
		}
	}
	return false
}

// lastBatchBefore returns the LSN of the last commit of a batch before lsn
// on the shard of lsn, or 0.
func (sc *Checker) lastBatchBefore(env Env, lsn logentry.LSN) logentry.LSN {
	shard := env.History.ShardOf[lsn]
	k, _ := slices.BinarySearch(env.History.LSNs, lsn)
	for k--; k >= 0; k-- {
		at := env.History.LSNs[k]
		if _, ok := env.History.CommitOp[at]; ok && env.History.ShardOf[at] == shard {
			return at
		}
	}
	return 0
}

// checkEmitted checks the event ce that the entry at lsn of operation i
// appended with the visibility v: its visible_at (EV-5), whether the entry
// schedules it or makes it visible, or keeps it out of its Stream for an
// INSERT INTO dead_letters() (TX-2), and its name (EV-5). cuts are the
// truncations of the batch.
func (sc *Checker) checkEmitted(env Env, lsn logentry.LSN, i int, ce *committedEvent, v wantVis, cuts []truncation) {
	op := env.History.Ops[i]
	add := func(invariant, format string, args ...any) {
		env.Findings.AddViolation(invariant, "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	ev := ce.event
	if at, ok := env.History.LeaderTime[lsn]; ok && at.UnixMicro() != ev.EmittedAt {
		add("TX-2", "gives the event %s the emitted_at %d, and its leader time is %d", ce.tag(), ev.EmittedAt, at.UnixMicro())
	}
	switch want := v.VisibleAt(ev.EmittedAt); {
	case ev.VisibleAt < want:
		add("EV-5", "gives the event %s the visible_at %d, before the time %d that its EMIT gives it", ce.tag(), ev.VisibleAt, want)
	case ev.VisibleAt > want:
		add("TX-2", "gives the event %s the visible_at %d, after the time %d that its EMIT gives it", ce.tag(), ev.VisibleAt, want)
	}
	// An event that is visible at its commit can leave in its own entry, to
	// make room for a later event of the batch, and a scheduled event only
	// with a CANCEL or a truncation of the batch.
	cut := slices.ContainsFunc(cuts, func(t truncation) bool { return t.covers(sc.names[ce.stream], ev) })
	if ev.VisibleAt > ev.EmittedAt && ce.schedAt != lsn && ce.canceledAt != lsn && !cut {
		add("TX-2", "appends the event %s, whose visible_at is after its commit time, and does not schedule it", ce.tag())
	}
	// An event that INSERT INTO dead_letters() puts in a DLQ is in that DLQ
	// alone, and not a part of its Stream.
	if ce.dlqOf != "" && (ce.heldAt != 0 || ce.schedAt != 0) {
		add("TX-2", "puts the event %s in the DLQ of %s with INSERT INTO dead_letters(), and writes its key of the index of its Stream", ce.tag(), ce.dlqOf)
	}
	if ev.HasName {
		if other := sc.heldBy(nameOf(ce), lsn-1); other != nil && other.unschedAt != lsn {
			add("EV-5", "emits the event %s with the name of the scheduled event %s", ce.tag(), other.tag())
		}
	}
}

// cancelOf returns the receipt of the CANCEL s with the parameters params,
// or false for a receipt that is not a parameter of a string.
func cancelOf(s *syntax.Cancel, params []history.Value) (string, bool) {
	p, ok := s.Receipt.(*syntax.Param)
	if !ok {
		return "", false
	}
	v, ok := sqlmodel.ParamOf(params, p)
	if !ok || v.String == nil {
		return "", false
	}
	return *v.String, true
}

// checkCancels checks EV-5 on the CANCEL statements of the batch of
// operation i, whose entry at lsn committed: the receipt of each names an
// event that is scheduled before the entry, or that the batch emitted and
// that is not visible at the entry, and the entry deletes the event from
// the scheduled index and does not make it visible.
func (sc *Checker) checkCancels(env Env, lsn logentry.LSN, i int) {
	op := env.History.Ops[i]
	add := func(format string, args ...any) {
		env.Findings.AddViolation("EV-5", "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	for j, s := range env.History.Statements[i] {
		cs, ok := s.(*syntax.Cancel)
		if !ok {
			continue
		}
		if cs.Name != nil {
			sc.checkNamedCancel(env, lsn, i, j, cs, add)
			continue
		}
		text, ok := cancelOf(cs, op.Request.Steps()[j].Params)
		if !ok {
			add("has the CANCEL %d, whose receipt is no string that the checks know", j)
			continue
		}
		r, err := streamkey.DecodeReceipt(text)
		if err != nil {
			add("has the CANCEL %d, whose receipt is not a receipt", j)
			continue
		}
		ce := sc.byID[r.EventID]
		if ce == nil || ce.stream != logentry.StreamID(r.ObjectID) {
			add("has the CANCEL %d, whose receipt names no event that a committed entry appended", j)
			continue
		}
		switch {
		case ce.canceledAt != 0:
			add("has the CANCEL %d of the event %s, which the CANCEL of operation %d canceled at LSN %d", j, ce.tag(), env.History.Ops[ce.canceledBy].ID, ce.canceledAt)
			continue
		case ce.heldAt != 0 && ce.heldAt < lsn:
			add("has the CANCEL %d of the event %s, which became visible at LSN %d", j, ce.tag(), ce.heldAt)
			continue
		case ce.unschedAt != 0 && ce.unschedAt < lsn:
			add("has the CANCEL %d of the event %s, which the committed entry at LSN %d deleted", j, ce.tag(), ce.unschedAt)
			continue
		case ce.lsn < lsn && ce.schedAt == 0:
			add("has the CANCEL %d of the event %s, which the committed entry at LSN %d did not schedule", j, ce.tag(), ce.lsn)
			continue
		case ce.event.VisibleAt <= ce.event.EmittedAt:
			add("has the CANCEL %d of the event %s, which is visible at its commit", j, ce.tag())
			continue
		case ce.schedAt != 0 && r.Token.Raw() != ce.sched.Token:
			add("has the CANCEL %d of the event %s, with a receipt of another token than the event has", j, ce.tag())
			continue
		}
		ce.canceledAt, ce.canceledBy = lsn, i
		switch {
		case ce.heldAt == lsn:
			add("has the CANCEL %d of the event %s, and makes the event visible", j, ce.tag())
		case ce.schedAt != 0 && ce.unschedAt != lsn:
			add("has the CANCEL %d of the event %s, and keeps the event in the scheduled index", j, ce.tag())
		}
	}
}

// checkNamedCancel checks EV-5 on the CANCEL NAMED cs, statement j of
// operation i, whose entry at lsn committed: the entry deletes from the
// scheduled index the event of its target and of the tenant of the batch
// with its name that is scheduled before the entry, or that the batch
// emitted before the CANCEL, and makes no such event visible. The load
// cancels by name only an event that its batch emitted (renameOn), whose
// CANCEL asserts that it cancels one event.
func (sc *Checker) checkNamedCancel(env Env, lsn logentry.LSN, i, j int, cs *syntax.Cancel, add func(format string, args ...any)) {
	op := env.History.Ops[i]
	p, ok := cs.Name.(*syntax.Param)
	var v history.Value
	if ok {
		v, ok = sqlmodel.ParamOf(op.Request.Steps()[j].Params, p)
	}
	if !ok || v.String == nil {
		add("has the CANCEL %d, whose name is no string that the checks know", j)
		return
	}
	tn, hasTn := op.Request.Tenant.Get()
	n := nameScope{stream: sc.ids[cs.Target.Name.Name], hasTenant: hasTn, tenant: tn, name: *v.String}
	ce := sc.heldBy(n, lsn-1)
	if ce == nil {
		// The first event of the name that the batch emitted.
		for _, e := range sc.appended[lsn] {
			if nameOf(e) == n && e.canceledAt == 0 && (ce == nil || e.pos < ce.pos) {
				ce = e
			}
		}
	}
	if ce == nil {
		add("has the CANCEL %d of the name of no scheduled event, which asserts that it cancels one", j)
		return
	}
	ce.canceledAt, ce.canceledBy = lsn, i
	sc.namedCancels++
	switch {
	case ce.heldAt == lsn:
		add("has the CANCEL %d of the event %s by its name, and makes the event visible", j, ce.tag())
	case ce.schedAt != 0 && ce.unschedAt != lsn:
		add("has the CANCEL %d of the event %s by its name, and keeps the event in the scheduled index", j, ce.tag())
	}
}

// receiptNames returns how the receipt text does not name the event ce, or
// "".
func receiptNames(text string, ce *committedEvent) string {
	r, err := streamkey.DecodeReceipt(text)
	switch {
	case err != nil:
		return "is not a receipt"
	case r.Kind != streamkey.ReceiptScheduled:
		return "is not the receipt of a scheduled event"
	case r.EventID != ce.event.EventID || r.ObjectID != ids.ObjectID(uint64(ce.stream)):
		return "names another event"
	}
	id, has := r.Tenant.ID()
	if has != ce.event.HasTenant || has && sqlmodel.TenantRef(uint64(r.Tenant.TypeID()), id) != ce.event.Tenant {
		return "names another tenant"
	}
	if ce.schedAt != 0 && r.Token.Raw() != ce.sched.Token {
		return "has another token than the event"
	}
	return ""
}

// isDescriptorKey reports whether key is the key of a definition of an
// object of the catalog.
func IsDescriptorKey(key []byte) bool { return bytes.HasPrefix(key, keys.Descriptor.Tag()) }

// droppedObject returns the object whose definition the delete of key
// deletes. ok is false for another key.
func DroppedObject(key []byte) (catalog.ObjectID, bool) {
	if !IsDescriptorKey(key) {
		return 0, false
	}
	id, err := catalog.DecodeDescriptorKey(key)
	return id, err == nil
}

// checkScheduledRead checks the event e that the statement j of operation i
// read with scheduled_events(), which is the committed event ce: its receipt
// names it (EV-5), a committed entry scheduled it, and no batch that
// committed at or before lower removed it from the scheduled index (TX-2).
// lower is the LSN of the latest commit of a batch that succeeded before
// the read started.
func (sc *Checker) checkScheduledRead(env Env, i, j int, e ReadEvent, ce *committedEvent, lower logentry.LSN) {
	op := env.History.Ops[i]
	if d := receiptNames(e.receipt, ce); d != "" {
		env.Findings.AddViolation("EV-5", "statement %d of operation %d reads the scheduled event %s with a receipt that %s", j, op.ID, ce.tag(), d)
	}
	switch {
	case ce.schedAt == 0:
		env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the event %s among the scheduled events, and no committed entry scheduled it", j, op.ID, ce.tag())
	case ce.unschedBy >= 0 && ce.unschedAt <= lower:
		env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the scheduled event %s, which the committed entry at LSN %d of operation %d removed from the scheduled events, and a batch that succeeded before the read started committed at LSN %d", j, op.ID, ce.tag(), ce.unschedAt, env.History.Ops[ce.unschedBy].ID, lower)
	}
}

// checkReadReceipts checks the receipts that the statement j of operation i
// read from the scheduled events of the Stream name in the result res, as
// checkScheduledRead does, and that a read with a tenant ID returns only
// the receipts of its tenant (TN-1).
func (sc *Checker) checkReadReceipts(env Env, i, j int, name string, res history.StepResult, lower logentry.LSN) {
	op := env.History.Ops[i]
	col := slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == "_receipt" })
	if col < 0 {
		return
	}
	for _, row := range res.Rows {
		v := row[col].String
		if v == nil {
			env.Findings.AddViolation("", "statement %d of operation %d reads a receipt of the Stream %s that is not a STRING", j, op.ID, name)
			continue
		}
		r, err := streamkey.DecodeReceipt(*v)
		ce := sc.byID[r.EventID]
		if err != nil || ce == nil {
			env.Findings.AddViolation("TX-2", "statement %d of operation %d reads a receipt of the Stream %s that names no committed event", j, op.ID, name)
			continue
		}
		if tn, hasTn := op.Request.Tenant.Get(); hasTn && (!ce.event.HasTenant || ce.event.Tenant != tn) {
			env.Findings.AddViolation("TN-1", "statement %d of operation %d with the tenant %s reads the receipt of the event %s %s", j, op.ID, tn, ce.tag(), checkcore.DescribeTenant(ce.event.HasTenant, ce.event.Tenant))
		}
		sc.checkScheduledRead(env, i, j, ReadEvent{receipt: *v}, ce, lower)
	}
}

// optionalOf returns s when has is true, and no value otherwise: an optional
// field of an event of the log as a key of the state holds it.
func optionalOf(has bool, s string) opt.Val[string] {
	if !has {
		return opt.None[string]()
	}
	return opt.Some(s)
}
