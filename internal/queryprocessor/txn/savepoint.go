package txn

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// Savepoint records an in-place O(|stmt|) undo log for one statement running
// on a Tx. Only one Savepoint may be active on a Tx at a time.
//
// Each mutable map entry touched after Savepoint is captured once with its
// prior state (cloning *bitmapEdit slices before mutation so prior-step edits
// remain untouched), and append-only slices record their starting lengths.
// Savepoint covers writes, bitmap edits, range deletes, reads, preconditions,
// schema uses, event operations, counter floors, and account byte counts; it
// does not cover Record, FenceTenant, UnfenceTenant, or BeginStatement.
//
// Numbers already allocated from Leader (counterUse.taken) and object IDs
// (gaveIDs) are never returned on Rollback, so any counter created during the
// savepoint with taken > 0 stays registered with its byte charge accounted.
type Savepoint struct {
	tx   *Tx
	done bool

	acctWrites int64
	acctReads  int64

	writes       map[string]writeUndo
	bitmaps      map[string]bitmapUndo
	hasDeletes   bool
	deletes      []deletion
	putsOnCommit bool
	stampsLen    int

	readsLen         int
	readsOverwrite   map[int]Read
	namesLen         int
	savedSources     bool
	sourceStep       int
	sources          []sourced
	savedSpans       bool
	spansStep        int
	spans            map[string]struct{}
	addedSpans       []string
	savedReverse     bool
	reverseStep      int
	reverse          map[reverseKey]int
	addedReverse     []reverseKey
	first            opt.Val[firstTable]
	hasShared        bool
	preconditionsLen int

	addedUsed        []catalog.ObjectID
	definitionsLen   int
	truncated        map[catalog.ObjectID]truncUndo
	truncatedDefsLen int
	wroteCatalog     bool
	columnUsesLen    int
	addedUsedParts   []usedPart
	written          map[catalog.ObjectID]writtenUndo
	linkUsesLen      int
	addedUsedLinks   []usedLink
	ddlChecksLen     int
	deletedTables    map[catalog.ObjectID]deletedTableUndo

	eventsOpsLen   int
	eventsEmits    int
	eventsBytes    int64
	eventsFinish   func(commitrequest.Finalized, [][16]byte) error
	outbox         map[string]outboxUndo
	named          map[string]namedUndo
	addedCanceled  []string
	addedReceipts  []string
	addedSettled   [][16]byte
	addedDLQEvents []string
	addedDLQTrunc  []streamTenant
	addedDLQPurged []keyspace.Tenant

	counterOrderLen int
	counterFloors   map[*counterUse]counterFloorUndo
}

type writeUndo struct {
	existed bool
	val     write
}

type bitmapUndo struct {
	existed bool
	edit    *bitmapEdit
}

type truncUndo struct {
	existed bool
	val     truncation
}

type writtenUndo struct {
	existed    bool
	columnsLen int
	namesLen   int
	identsLen  int
}

type outboxUndo struct {
	existed bool
	val     uint64
}

type namedUndo struct {
	existed bool
	val     namedEvent
}

type counterFloorUndo struct {
	floor uint64
	limit uint64
}

type deletedTableUndo struct {
	existed bool
	val     deletedTable
}

// Savepoint begins an undo savepoint on t. It returns an error when another
// savepoint is already active on t.
func (t *Tx) Savepoint() (*Savepoint, error) {
	if t.sp != nil {
		return nil, errors.New("savepoint already active on transaction")
	}
	s := &Savepoint{
		tx:               t,
		acctWrites:       t.acct.Writes(),
		acctReads:        t.acct.ReadRecord(),
		putsOnCommit:     t.writes.putsOnCommit,
		stampsLen:        len(t.writes.stamps),
		readsLen:         len(t.occ.reads.reads),
		namesLen:         len(t.occ.reads.names),
		first:            t.occ.reads.first,
		hasShared:        t.occ.reads.hasShared,
		preconditionsLen: len(t.occ.preconditions),
		definitionsLen:   len(t.schema.definitions),
		truncatedDefsLen: len(t.schema.truncatedDefs),
		wroteCatalog:     t.schema.wroteCatalog,
		columnUsesLen:    len(t.schema.columnUses),
		linkUsesLen:      len(t.schema.linkUses),
		ddlChecksLen:     len(t.schema.ddlChecks),
		eventsOpsLen:     len(t.events.ops),
		eventsEmits:      t.events.emits,
		eventsBytes:      t.events.bytes,
		eventsFinish:     t.events.finish,
		counterOrderLen:  len(t.alloc.counterOrder),
	}
	t.sp = s
	return s, nil
}

// CounterBase returns max(u.floor, u.taken) for the counter of m on s's
// transaction, or 0 when the transaction has not used m.
func (s *Savepoint) CounterBase(m commitrequest.Mark) uint64 {
	if s == nil || s.done {
		return 0
	}
	u, ok := s.tx.alloc.counters[string(m.Key)]
	if !ok {
		return 0
	}
	return max(u.floor, u.taken)
}

// ConfirmNumbers atomically verifies and allocates every slot of takes from
// the leader, updating counterUse.taken only when every slot matches.
// A CounterDeleted error is mapped to TX_CONFLICT as in Tx.TakeNumber.
func (s *Savepoint) ConfirmNumbers(takes []commitrequest.CounterTake) (commitrequest.CounterTakeOutcome, error) {
	if s == nil || s.done {
		return nil, errors.New("savepoint is not active")
	}
	if len(takes) == 0 {
		return commitrequest.CounterTakesMatched{}, nil
	}
	t := s.tx
	uses := make(map[string]*counterUse, len(takes))
	for _, tk := range takes {
		k := string(tk.Mark.Key)
		if _, ok := uses[k]; ok {
			continue
		}
		u, err := t.counter(tk.Mark)
		if err != nil {
			return nil, err
		}
		uses[k] = u
	}
	res, err := t.alloc.lead.TakeNumbersIfMatch(t.acct.Request().Context(), takes, t.snaps.LSN())
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return nil, counterDeletedErr(err)
	}
	if err != nil {
		return nil, err
	}
	switch res.(type) {
	case commitrequest.CounterTakesMatched:
		for _, tk := range takes {
			u := uses[string(tk.Mark.Key)]
			u.taken = max(u.taken, tk.Want)
		}
	case commitrequest.CounterTakesFull, commitrequest.CounterTakesMismatch:
	default:
		return nil, fmt.Errorf("unexpected counter take outcome %T", res)
	}
	return res, nil
}

// Commit keeps all mutations made since Savepoint and ends s in O(1).
// Calling Commit after Commit or Rollback is a no-op.
func (s *Savepoint) Commit() {
	if s == nil || s.done {
		return
	}
	s.done = true
	s.tx.sp = nil
	s.tx = nil
}

// Rollback restores all state recorded by s and reconciles the transaction
// account byte counts, leaving counterUse.taken and gaveIDs intact.
// Calling Rollback after Rollback or Commit is a no-op.
func (s *Savepoint) Rollback() {
	if s == nil || s.done {
		return
	}
	t := s.tx
	s.done = true
	t.sp = nil
	s.tx = nil

	s.rollbackWrites(t)
	s.rollbackReads(t)
	s.rollbackSchema(t)
	s.rollbackEvents(t)
	keptCounterBytes := s.rollbackCounters(t)
	t.acct.RestoreCounts(s.acctWrites+keptCounterBytes, s.acctReads)
}

func (s *Savepoint) rollbackWrites(t *Tx) {
	var removedWrites map[string]struct{}
	for k, u := range s.writes {
		_, nowPresent := t.writes.writes[k]
		if u.existed {
			t.writes.writes[k] = u.val
			if !nowPresent {
				t.writes.order.add(k)
			}
		} else if nowPresent {
			delete(t.writes.writes, k)
			if removedWrites == nil {
				removedWrites = map[string]struct{}{}
			}
			removedWrites[k] = struct{}{}
		}
	}
	if len(removedWrites) > 0 {
		t.writes.order.removeAll(removedWrites)
	}
	var removedBitmaps map[string]struct{}
	for k, u := range s.bitmaps {
		_, nowPresent := t.writes.bitmaps[k]
		if u.existed {
			t.writes.bitmaps[k] = u.edit
			if !nowPresent {
				t.writes.bitmapOrder.add(k)
			}
		} else if nowPresent {
			delete(t.writes.bitmaps, k)
			if removedBitmaps == nil {
				removedBitmaps = map[string]struct{}{}
			}
			removedBitmaps[k] = struct{}{}
		}
	}
	if len(removedBitmaps) > 0 {
		t.writes.bitmapOrder.removeAll(removedBitmaps)
	}
	if s.hasDeletes {
		t.writes.deletes = s.deletes
	}
	t.writes.putsOnCommit = s.putsOnCommit
	clear(t.writes.stamps[s.stampsLen:])
	t.writes.stamps = t.writes.stamps[:s.stampsLen]
}

func (s *Savepoint) rollbackReads(t *Tx) {
	rs := &t.occ.reads
	for i, r := range s.readsOverwrite {
		if i < s.readsLen {
			rs.reads[i] = r
		}
	}
	clear(rs.reads[s.readsLen:])
	rs.reads = rs.reads[:s.readsLen]
	clear(rs.names[s.namesLen:])
	rs.names = rs.names[:s.namesLen]
	if s.savedSources {
		rs.sourceStep, rs.sources = s.sourceStep, s.sources
	}
	if s.savedSpans {
		rs.step, rs.spans = s.spansStep, s.spans
	} else {
		for _, k := range s.addedSpans {
			delete(rs.spans, k)
		}
	}
	if s.savedReverse {
		rs.reverseStep, rs.reverse = s.reverseStep, s.reverse
	} else {
		for _, k := range s.addedReverse {
			delete(rs.reverse, k)
		}
	}
	rs.first, rs.hasShared = s.first, s.hasShared
	clear(t.occ.preconditions[s.preconditionsLen:])
	t.occ.preconditions = t.occ.preconditions[:s.preconditionsLen]
}

func (s *Savepoint) rollbackSchema(t *Tx) {
	sc := &t.schema
	for _, id := range s.addedUsed {
		delete(sc.used, id)
	}
	clear(sc.definitions[s.definitionsLen:])
	sc.definitions = sc.definitions[:s.definitionsLen]
	for id, u := range s.truncated {
		if u.existed {
			if sc.truncated == nil {
				sc.truncated = map[catalog.ObjectID]truncation{}
			}
			sc.truncated[id] = u.val
		} else {
			delete(sc.truncated, id)
		}
	}
	clear(sc.truncatedDefs[s.truncatedDefsLen:])
	sc.truncatedDefs = sc.truncatedDefs[:s.truncatedDefsLen]
	sc.wroteCatalog = s.wroteCatalog
	clear(sc.columnUses[s.columnUsesLen:])
	sc.columnUses = sc.columnUses[:s.columnUsesLen]
	for _, k := range s.addedUsedParts {
		delete(sc.usedParts, k)
	}
	for id, u := range s.written {
		if !u.existed {
			delete(sc.written, id)
			continue
		}
		w := sc.written[id]
		clear(w.columns[u.columnsLen:])
		w.columns = w.columns[:u.columnsLen]
		clear(w.names[u.namesLen:])
		w.names = w.names[:u.namesLen]
		clear(w.idents[u.identsLen:])
		w.idents = w.idents[:u.identsLen]
	}
	clear(sc.linkUses[s.linkUsesLen:])
	sc.linkUses = sc.linkUses[:s.linkUsesLen]
	for _, k := range s.addedUsedLinks {
		delete(sc.usedLinks, k)
	}
	clear(sc.ddlChecks[s.ddlChecksLen:])
	sc.ddlChecks = sc.ddlChecks[:s.ddlChecksLen]
	for id, u := range s.deletedTables {
		if u.existed {
			if sc.deletedTables == nil {
				sc.deletedTables = map[catalog.ObjectID]deletedTable{}
			}
			sc.deletedTables[id] = u.val
		} else {
			delete(sc.deletedTables, id)
		}
	}
}

func (s *Savepoint) rollbackEvents(t *Tx) {
	ev := &t.events
	clear(ev.ops[s.eventsOpsLen:])
	ev.ops = ev.ops[:s.eventsOpsLen]
	ev.emits = s.eventsEmits
	ev.bytes = s.eventsBytes
	ev.finish = s.eventsFinish
	for k, u := range s.outbox {
		if u.existed {
			ev.outbox[k] = u.val
		} else {
			delete(ev.outbox, k)
		}
	}
	for k, u := range s.named {
		if u.existed {
			ev.names.named[k] = u.val
		} else {
			delete(ev.names.named, k)
		}
	}
	for _, k := range s.addedCanceled {
		delete(ev.names.canceled, k)
	}
	for _, k := range s.addedReceipts {
		delete(ev.receipts, k)
	}
	for _, id := range s.addedSettled {
		delete(ev.caused.settledSeen, id)
	}
	for _, k := range s.addedDLQEvents {
		delete(ev.dlq.events, k)
	}
	for _, k := range s.addedDLQTrunc {
		delete(ev.dlq.truncated, k)
	}
	for _, k := range s.addedDLQPurged {
		delete(ev.dlq.purged, k)
	}
}

func (s *Savepoint) rollbackCounters(t *Tx) int64 {
	for u, prev := range s.counterFloors {
		u.floor, u.limit = prev.floor, prev.limit
	}
	var keptBytes int64
	tail := t.alloc.counterOrder[s.counterOrderLen:]
	keep := t.alloc.counterOrder[:s.counterOrderLen]
	for _, u := range tail {
		if u.taken > 0 {
			u.floor, u.limit = 0, 0
			keep = append(keep, u)
			keptBytes += int64(len(u.mark.Key) + counterSize(u.mark))
		} else {
			delete(t.alloc.counters, string(u.mark.Key))
		}
	}
	clear(t.alloc.counterOrder[len(keep):])
	t.alloc.counterOrder = keep
	return keptBytes
}

func (s *Savepoint) beforeWriteKey(t *Tx, k string) {
	if s == nil {
		return
	}
	if _, ok := s.writes[k]; !ok {
		if s.writes == nil {
			s.writes = map[string]writeUndo{}
		}
		val, existed := t.writes.writes[k]
		s.writes[k] = writeUndo{existed: existed, val: val}
	}
	if _, hadBM := t.writes.bitmaps[k]; hadBM {
		s.beforeBitmapKey(t, k)
	}
}

func (s *Savepoint) beforeBitmapKey(t *Tx, k string) {
	if s == nil {
		return
	}
	if _, ok := s.bitmaps[k]; ok {
		return
	}
	if s.bitmaps == nil {
		s.bitmaps = map[string]bitmapUndo{}
	}
	e, existed := t.writes.bitmaps[k]
	if !existed {
		s.bitmaps[k] = bitmapUndo{existed: false}
		return
	}
	// Preserve the original *bitmapEdit untouched and swap a clone into the
	// buffer so in-place slice updates never mutate pre-savepoint state.
	s.bitmaps[k] = bitmapUndo{existed: true, edit: e}
	t.writes.bitmaps[k] = &bitmapEdit{set: slices.Clone(e.set), clear: slices.Clone(e.clear)}
}

func (s *Savepoint) beforeDelRanges(t *Tx, ranges []KeySpan) {
	if s == nil {
		return
	}
	if !s.hasDeletes {
		s.hasDeletes = true
		s.deletes = make([]deletion, len(t.writes.deletes))
		for i, d := range t.writes.deletes {
			s.deletes[i] = deletion{ranges: slices.Clone(d.ranges), of: d.of}
		}
	}
	for _, r := range ranges {
		for _, k := range t.writes.keys(r) {
			s.beforeWriteKey(t, k)
		}
		for _, k := range t.writes.bitmapKeys(r) {
			s.beforeBitmapKey(t, k)
		}
	}
}

func (s *Savepoint) recordSourcesReset(rs *readSet) {
	if s == nil || s.savedSources {
		return
	}
	s.savedSources = true
	s.sourceStep = rs.sourceStep
	s.sources = slices.Clone(rs.sources)
}

func (s *Savepoint) recordSpansReset(rs *readSet) {
	if s == nil || s.savedSpans {
		return
	}
	s.savedSpans = true
	s.spansStep = rs.step
	s.spans = rs.spans
}

func (s *Savepoint) recordAddedSpan(k string) {
	if s == nil || s.savedSpans {
		return
	}
	s.addedSpans = append(s.addedSpans, k)
}

func (s *Savepoint) recordReverseReset(rs *readSet) {
	if s == nil || s.savedReverse {
		return
	}
	s.savedReverse = true
	s.reverseStep = rs.reverseStep
	s.reverse = rs.reverse
}

func (s *Savepoint) recordAddedReverse(k reverseKey) {
	if s == nil || s.savedReverse {
		return
	}
	s.addedReverse = append(s.addedReverse, k)
}

func (s *Savepoint) beforeReadOverwrite(rs *readSet, idx int) {
	if s == nil || idx >= s.readsLen {
		return
	}
	if _, ok := s.readsOverwrite[idx]; ok {
		return
	}
	if s.readsOverwrite == nil {
		s.readsOverwrite = map[int]Read{}
	}
	s.readsOverwrite[idx] = rs.reads[idx]
}

func (s *Savepoint) recordAddedUsed(id catalog.ObjectID) {
	if s == nil {
		return
	}
	s.addedUsed = append(s.addedUsed, id)
}

func (s *Savepoint) beforeTruncated(sc *schemaUseTracker, id catalog.ObjectID) {
	if s == nil {
		return
	}
	if _, ok := s.truncated[id]; ok {
		return
	}
	if s.truncated == nil {
		s.truncated = map[catalog.ObjectID]truncUndo{}
	}
	tr, existed := sc.truncated[id]
	if existed {
		tr.tenants = maps.Clone(tr.tenants)
	}
	s.truncated[id] = truncUndo{existed: existed, val: tr}
}

func (s *Savepoint) recordAddedUsedPart(k usedPart) {
	if s == nil {
		return
	}
	s.addedUsedParts = append(s.addedUsedParts, k)
}

func (s *Savepoint) beforeWritten(sc *schemaUseTracker, id catalog.ObjectID) {
	if s == nil {
		return
	}
	if _, ok := s.written[id]; ok {
		return
	}
	if s.written == nil {
		s.written = map[catalog.ObjectID]writtenUndo{}
	}
	w, existed := sc.written[id]
	if !existed {
		s.written[id] = writtenUndo{existed: false}
		return
	}
	s.written[id] = writtenUndo{
		existed:    true,
		columnsLen: len(w.columns),
		namesLen:   len(w.names),
		identsLen:  len(w.idents),
	}
}

func (s *Savepoint) recordAddedUsedLink(k usedLink) {
	if s == nil {
		return
	}
	s.addedUsedLinks = append(s.addedUsedLinks, k)
}

func (s *Savepoint) beforeDeletedTable(sc *schemaUseTracker, id catalog.ObjectID) {
	if s == nil {
		return
	}
	if _, ok := s.deletedTables[id]; ok {
		return
	}
	if s.deletedTables == nil {
		s.deletedTables = map[catalog.ObjectID]deletedTableUndo{}
	}
	val, existed := sc.deletedTables[id]
	s.deletedTables[id] = deletedTableUndo{existed: existed, val: val}
}

func (s *Savepoint) beforeOutbox(ev *eventTxBuffer, k string) {
	if s == nil {
		return
	}
	if _, ok := s.outbox[k]; ok {
		return
	}
	if s.outbox == nil {
		s.outbox = map[string]outboxUndo{}
	}
	v, existed := ev.outbox[k]
	s.outbox[k] = outboxUndo{existed: existed, val: v}
}

func (s *Savepoint) beforeNamed(ev *eventTxBuffer, k string) {
	if s == nil {
		return
	}
	if _, ok := s.named[k]; ok {
		return
	}
	if s.named == nil {
		s.named = map[string]namedUndo{}
	}
	v, existed := ev.names.named[k]
	s.named[k] = namedUndo{existed: existed, val: v}
}

func (s *Savepoint) recordAddedCanceled(m map[string]struct{}, k string) {
	if s == nil {
		return
	}
	if _, ok := m[k]; !ok {
		s.addedCanceled = append(s.addedCanceled, k)
	}
}

func (s *Savepoint) recordAddedReceipt(k string) {
	if s == nil {
		return
	}
	s.addedReceipts = append(s.addedReceipts, k)
}

func (s *Savepoint) recordAddedSettled(id [16]byte) {
	if s == nil {
		return
	}
	s.addedSettled = append(s.addedSettled, id)
}

func (s *Savepoint) recordAddedDLQEvent(k string) {
	if s == nil {
		return
	}
	s.addedDLQEvents = append(s.addedDLQEvents, k)
}

func (s *Savepoint) recordAddedDLQTrunc(m map[streamTenant]struct{}, k streamTenant) {
	if s == nil {
		return
	}
	if _, ok := m[k]; !ok {
		s.addedDLQTrunc = append(s.addedDLQTrunc, k)
	}
}

func (s *Savepoint) recordAddedDLQPurged(m map[keyspace.Tenant]struct{}, k keyspace.Tenant) {
	if s == nil {
		return
	}
	if _, ok := m[k]; !ok {
		s.addedDLQPurged = append(s.addedDLQPurged, k)
	}
}

func (s *Savepoint) beforeCounterFloor(u *counterUse) {
	if s == nil {
		return
	}
	if _, ok := s.counterFloors[u]; ok {
		return
	}
	if s.counterFloors == nil {
		s.counterFloors = map[*counterUse]counterFloorUndo{}
	}
	s.counterFloors[u] = counterFloorUndo{floor: u.floor, limit: u.limit}
}
