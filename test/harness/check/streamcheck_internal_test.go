package check

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The tests of the checks of the Streams give the checks a history and
// committed entries that they write by hand: the entries of the events, and
// not the rows, which the other checks of the history check. Each test
// breaks one rule of a history that keeps them all, and expects the
// violation of the invariant of the rule.

// The Streams of the tests, by their IDs, and the shard of the tenant.
const (
	keepID  logentry.StreamID = 41
	limitID logentry.StreamID = 42
	schedID logentry.StreamID = 43
	shardA                    = "shard_1"
)

// streamHistory is a history and committed entries that a test of the checks
// of the Streams writes.
type streamHistory struct {
	t   *testing.T
	ops []history.Op
	// consumes are the records of the lone extensions of scheduled events.
	consumes []history.ConsumeRecord
	// tables holds the shapes of the events of the Streams of the tests by
	// their names, which take testEventTable when they have none.
	tables map[string]*catalog.Table
	// commits are the entries of the history, in the commit order.
	commits []streamCommit
}

// streamCommit is a committed entry of the events: the operation of its
// batch, or -1, its shard, the events that it appends, with their keys of the
// index by sequence number, the events that it appends and schedules, with
// their keys of the scheduled index by event ID, the events of earlier
// entries that it makes visible, and its other mutations of the Streams
// after them. outbox are its mutations of the keys of the events of EMIT
// ASYNC INTO. leader is its leader time in microseconds, or 0 for an entry
// whose leader time the checks do not read. sends are the other sends of the
// key of its batch, which the checks give the entry too. bound are the steps
// with which its batch ran across a rename (boundSteps), or nil.
type streamCommit struct {
	op      int
	shard   string
	events  []streamEventOf
	sched   []streamEventOf
	promote []streamEventOf
	more    []logentry.Mutation
	outbox  []logentry.Mutation
	leader  int64
	sends   []int
	bound   []history.Step
}

// streamEventOf is an event of a Stream.
type streamEventOf struct {
	stream logentry.StreamID
	event  logentry.StreamEvent
}

// addOp adds the operation of a request with the statements steps, which
// ended with the outcome o and the response res, and returns its index.
func (h *streamHistory) addOp(method, tenant string, o history.Outcome, res *history.Response, steps ...history.Step) int {
	i := len(h.ops)
	var tnOpt opt.Val[string]
	if tenant != "" {
		tnOpt = opt.Some(tenant)
	}
	var body history.RequestBody = history.ExecuteTxRequest{Steps: steps}
	switch method {
	case history.MethodQuery:
		body = history.QueryRequest{Step: steps[0]}
	case history.MethodTransaction:
		body = history.TransactionRequest{Steps: steps}
	}
	h.ops = append(h.ops, history.Op{ID: i, Request: &history.Request{Tenant: tnOpt, Body: body}, Outcome: o, Response: res, Invoked: 2 * i, Ended: 2*i + 1})
	return i
}

// eventOf returns an event of the tenant tn, or of no tenant, with the
// sequence number seq, whose payload begins with the tag of the marker m and
// the place k.
func eventOf(tn string, seq uint64, m int64, k int, size int) logentry.StreamEvent {
	e := logentry.StreamEvent{Seq: ids.StreamSeq(seq), EmittedAt: ids.EpochMicros(seq) * 1000, VisibleAt: ids.EpochMicros(seq) * 1000, HasTenant: tn != "", TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: tn}
	e.EventID[0], e.EventID[1], e.EventID[15] = byte(m), byte(k), byte(seq)
	e.Payload = logentry.NewEventBytes(loadEventBytes("order.created", workload.EventTag(m, k)+strings.Repeat("x", size)))
	return e
}

// loadEventBytes returns the bytes of the columns of an event of the load
// of the type typ and the payload payload.
func loadEventBytes(typ, payload string) []byte {
	data, err := codec.EncodeEventColumns(workload.EventDecodeColumns, []types.Value{types.StringValue(typ), types.BytesValue(payload)})
	if err != nil {
		panic(err)
	}
	return data
}

// withEventType returns e with the type typ.
func withEventType(e logentry.StreamEvent, typ string) logentry.StreamEvent {
	_, payload := EventText(e)
	e.Payload = logentry.NewEventBytes(loadEventBytes(typ, payload))
	return e
}

// emitOfEvent returns the EMIT of the event e to the Stream name.
func emitOfEvent(name string, e logentry.StreamEvent) history.Step {
	typ, payload := EventText(e)
	return history.Step{SQL: "EMIT INTO " + name + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(typ), history.BytesValue([]byte(payload))}}
}

// readRow returns the row of the event e in a read of SELECT *.
func readRow(e logentry.StreamEvent) []history.Value {
	tn := history.NullValue()
	if e.HasTenant {
		tn = history.StringValue(e.Tenant)
	}
	typ, payload := EventText(e)
	return []history.Value{
		history.UUIDValue(EventIDText(e.EventID)), history.Uint64Value(uint64(e.Seq)), microsValue(int64(e.EmittedAt)), microsValue(int64(e.VisibleAt)),
		history.NullValue(), history.NullValue(), history.Value{Map: &[]history.MapEntry{}}, tn, history.StringValue(typ), history.BytesValue([]byte(payload)),
	}
}

// microsValue returns the TIMESTAMP of the time us in microseconds since the
// Unix epoch.
func microsValue(us int64) history.Value { return history.TimestampValue(us/1e6, int32(us%1e6*1000)) }

// readResult returns the result of SELECT * of a Stream that returns the
// events.
func readResult(events ...logentry.StreamEvent) history.StepResult {
	res := history.StepResult{}
	for _, name := range []string{"_event_id", "_seq", "_emitted_at", "_visible_at", "_ordering_key", "_name", "_headers", "g", "type", "payload"} {
		res.Columns = append(res.Columns, history.Column{Name: name})
	}
	for _, e := range events {
		res.Rows = append(res.Rows, readRow(e))
	}
	return res
}

// check runs the checks of the Streams on the history, and returns their
// violations.
func (h *streamHistory) check() []history.Violation {
	h.t.Helper()
	return h.checker().Violations()
}

// checker runs the checks of the Streams on the history, and returns the
// checker with what it read.
func (h *streamHistory) checker() *TxChecker {
	h.t.Helper()
	c := &TxChecker{
		ops:       h.ops,
		model:     txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
		ddl:       ddlcheck.NewChecker(),
		probes:    probecheck.NewChecker(len(h.ops)),
		idem:      idempotency.NewTracker(len(h.ops)),
		shardOf:   map[logentry.LSN]ids.ShardID{},
		streams:   streamcheck.NewChecker(),
		consumers: consumercheck.NewChecker(),
		fences:    fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()),
		schedules: schedulecheck.NewChecker(),
	}
	c.idem.Index().Group = make([]int, len(h.ops))
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, func(*history.Request, []syntax.Statement) (string, string) { return "", "" }); err != nil {
		h.t.Fatal(err)
	}
	for i := range h.ops {
		c.idem.Index().Group[i] = -1
	}
	seedNames := map[string]catalog.ObjectID{}
	seedStreams := map[catalog.ObjectID]*catalog.Stream{}
	for id, name := range map[logentry.StreamID]string{keepID: "ev_keep", limitID: "ev_drop", schedID: workload.SchedStream} {
		tbl := testEventTable(id)
		if t := h.tables[name]; t != nil {
			tbl = t
		}
		seedNames[name] = catalog.ObjectID(id)
		seedStreams[catalog.ObjectID(id)] = &catalog.Stream{ID: catalog.ObjectID(id), Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: tbl.Columns}}}
	}
	if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{StreamNames: seedNames, Streams: seedStreams}); err != nil {
		h.t.Fatal(err)
	}
	c.streams.ReadExtends(h.consumes)
	type testEventPlace struct {
		shard  ids.ShardID
		stream logentry.StreamID
	}
	ends := map[testEventPlace]uint64{}
	pos := map[[16]byte]uint64{}
	for k, cm := range h.commits {
		lsn := logentry.LSN(k + 1)
		var clock opt.Val[idempotency.CommitClock]
		if cm.leader != 0 {
			clock = opt.Some(idempotency.NewCommitClock(time.UnixMicro(cm.leader), ids.StampOf(time.UnixMicro(cm.leader))))
		}
		c.idem.RecordCommit(lsn, clock)
		c.shardOf[lsn] = ids.ShardID(cm.shard)
		if cm.op >= 0 {
			if len(cm.sends) > 0 && c.idem.Index().Group[cm.op] < 0 {
				opsInGroup := append([]int{cm.op}, cm.sends...)
				g := len(c.idem.Index().Groups)
				c.idem.Index().Groups = append(c.idem.Index().Groups, keyGroup{Ops: opsInGroup})
				for _, j := range opsInGroup {
					c.idem.Index().Group[j] = g
				}
			}
			c.idem.RecordMarkerCommit(c.ops, lsn, cm.op)
		} else if len(cm.sends) > 0 {
			c.idem.RecordMarkerCommit(c.ops, lsn, cm.sends[0])
		}
		if cm.bound != nil {
			c.idem.SetBoundSteps(lsn, cm.bound)
		}
		ch := txmodel.NewEntryChanges()
		ch.Outbox = cm.outbox
		for _, e := range slices.Concat(cm.events, cm.sched) {
			data, err := logentry.EncodeStreamEvent(e.event)
			if err != nil {
				h.t.Fatal(err)
			}
			end := testEventPlace{shard: ids.ShardID(cm.shard), stream: e.stream}
			ch.Events = append(ch.Events, logentry.StreamAppend{Stream: e.stream, Position: logentry.StreamPos(ends[end]), Events: [][]byte{data}})
			pos[e.event.EventID] = ends[end]
			ends[end]++
		}
		for _, e := range cm.events {
			ch.Events = append(ch.Events, visiblePut(h.t, e, pos[e.event.EventID]))
		}
		for _, e := range cm.sched {
			ch.Events = append(ch.Events, scheduledPut(h.t, e, pos[e.event.EventID]))
		}
		for _, e := range cm.promote {
			ch.Events = append(ch.Events, visiblePut(h.t, e, pos[e.event.EventID]), scheduledDelete(h.t, e))
		}
		ch.Events = append(ch.Events, cm.more...)
		if err := c.streams.Apply(c.streamEnv(), lsn, cm.op, streamcheck.ApplyChanges{
			Events:         ch.Events,
			Outbox:         ch.Outbox,
			StreamNames:    ch.StreamNames,
			Streams:        ch.Streams,
			Queues:         ch.Queues,
			ScheduleNames:  ch.ScheduleNames,
			DroppedObjects: ch.DroppedObjects,
		}); err != nil {
			h.t.Fatal(err)
		}
	}
	c.idem.BuildPurgeIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
	if err := c.streams.CheckReads(c.streamEnv()); err != nil {
		h.t.Fatal(err)
	}
	if err := c.streams.CheckEmitResults(c.streamEnv()); err != nil {
		h.t.Fatal(err)
	}
	return c
}

func TestStreamCheckAllowsTTLOriginAppendWithoutBatch(t *testing.T) {
	ev := logentry.StreamEvent{EventID: [16]byte{9}, Seq: 1, EmittedAt: 10, VisibleAt: 10}
	raw, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	app := []logentry.Mutation{logentry.StreamAppend{Stream: 1, Position: 1, Events: [][]byte{raw}}}
	newChecker := func() *TxChecker {
		return &TxChecker{
			model:     txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
			ddl:       ddlcheck.NewChecker(),
			probes:    probecheck.NewChecker(0),
			idem:      idempotency.NewTracker(0),
			shardOf:   map[logentry.LSN]ids.ShardID{},
			streams:   streamcheck.NewChecker(),
			consumers: consumercheck.NewChecker(),
			fences:    fencecheck.NewChecker(sqlmodel.DefaultTenantLayout()),
			schedules: schedulecheck.NewChecker(),
		}
	}

	cOK := newChecker()
	if err := cOK.streams.Apply(cOK.streamEnv(), 1, -1, streamcheck.ApplyChanges{Events: app, TTLOrigin: true}); err != nil {
		t.Fatal(err)
	}
	if vs := cOK.Violations(); len(vs) != 0 {
		t.Fatalf("TTLOrigin=true violations = %+v, want none", vs)
	}

	cBad := newChecker()
	if err := cBad.streams.Apply(cBad.streamEnv(), 1, -1, streamcheck.ApplyChanges{Events: app}); err != nil {
		t.Fatal(err)
	}
	if vs := cBad.Violations(); len(vs) != 1 || vs[0].Invariant != "TX-2" {
		t.Fatalf("TTLOrigin=false violations = %+v, want 1 TX-2", vs)
	}
}

// testEventTable returns the shape of the events of the Stream id of the
// tests: the columns type and payload of workload.EventDecodeColumns.
func testEventTable(id logentry.StreamID) *catalog.Table {
	return sqlmodel.EventTable(catalog.ObjectID(id), catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: slices.Clone(workload.EventDecodeColumns), MaxColumnID: 3}})
}

// visiblePut returns the write of the key of the index by sequence number of
// the event e at the position pos.
func visiblePut(t *testing.T, e streamEventOf, pos uint64) logentry.TablePut {
	t.Helper()
	key, err := streamkey.StreamBySeqKey(e.stream, tenantKey(e.event), e.event.Seq)
	if err != nil {
		t.Fatal(err)
	}
	value := streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: uint32(checkcore.EventSize(e.event))}, EmittedAt: e.event.EmittedAt, VisibleAt: e.event.VisibleAt})
	return logentry.TablePut{Key: key, Value: value}
}

// scheduledKey returns the key of the scheduled index by event ID of the
// event e.
func scheduledKey(t *testing.T, e streamEventOf) []byte {
	t.Helper()
	key, err := streamkey.StreamSchedByIDKey(e.stream, tenantKey(e.event), e.event.EventID)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// scheduledPut returns the write of the key of the scheduled index by event
// ID of the event e at the position pos, with the token of its receipt.
func scheduledPut(t *testing.T, e streamEventOf, pos uint64) logentry.TablePut {
	t.Helper()
	ev := e.event
	value := streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{
		StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: uint32(checkcore.EventSize(ev))}, Seq: ev.Seq, EmittedAt: ev.EmittedAt, VisibleAt: ev.VisibleAt,
		Token: tokenOf(ev), Name: optWhen(ev.HasName, ev.Name.Raw()), OrderingKey: optWhen(ev.HasOrderingKey, ev.OrderingKey.Raw()),
	})
	return logentry.TablePut{Key: scheduledKey(t, e), Value: value}
}

// scheduledDelete returns the delete of the key of the scheduled index by
// event ID of the event e.
func scheduledDelete(t *testing.T, e streamEventOf) logentry.TableDelete {
	t.Helper()
	return logentry.TableDelete{Key: scheduledKey(t, e)}
}

// tokenOf returns the token of the receipt of the event e in the tests.
func tokenOf(e logentry.StreamEvent) uint64 { return uint64(e.Seq)<<8 | uint64(e.EventID[0]) }

// tenantKey returns the tenant of the event e in a key.
func tenantKey(e logentry.StreamEvent) keyspace.Tenant {
	if e.HasTenant {
		return keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), e.Tenant)
	}
	return keyspace.NoTenant()
}

// purgeRange returns the range of the events of the tenant tn of the Stream
// id, which a TRUNCATE STREAM or a PURGE TENANT deletes.
func purgeRange(t *testing.T, id logentry.StreamID, tn string) logentry.TableDeleteRange {
	t.Helper()
	span, err := streamkey.StreamEventSpan(id, keyspace.ForTenant(ids.TenantTypeID(sqlmodel.TenantType), tn).Scope())
	if err != nil {
		t.Fatal(err)
	}
	return logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
}

// The events of goodStreamHistory.
var (
	eventA1 = eventOf(tenantA, 1, 1, 0, 10)
	eventA2 = eventOf(tenantA, 2, 2, 0, 10)
	event0  = eventOf("", 1, 3, 0, 10)
	eventB  = eventOf(tenantB, 1, 4, 0, 10)
)

// The operations of goodStreamHistory.
const (
	opStreamEmitA1 = iota
	opStreamEmitA2
	opStreamEmitNoTenant
	opStreamReadA
	opStreamReadEvery
	opStreamPurgeA
	opStreamReadAfterPurge
	opStreamEmitB
)

// goodStreamHistory returns a history that keeps every rule of the checks of
// the Streams: batches that emit events, reads, and a purge of a tenant.
func goodStreamHistory(t *testing.T) *streamHistory {
	h := &streamHistory{t: t}
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitOfEvent("ev_keep", eventA1))
	h.addOp(history.MethodTransaction, tenantA, history.OK, &history.Response{Emits: []history.EmitResult{{EventID: EventIDText(eventA2.EventID), Seq: uint64(eventA2.Seq)}}}, emitOfEvent("ev_keep", eventA2))
	h.addOp(history.MethodExecuteTx, "", history.OK, &history.Response{}, emitOfEvent("ev_keep", event0))
	read := history.Step{SQL: "SELECT * FROM ev_keep ORDER BY _seq"}
	h.addOp(history.MethodQuery, tenantA, history.OK, &history.Response{Results: []history.StepResult{readResult(eventA1, eventA2)}}, read)
	h.addOp(history.MethodQuery, "", history.OK, &history.Response{Results: []history.StepResult{readResult(eventA1, event0, eventA2)}}, read)
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, history.Step{SQL: "PURGE TENANT"})
	h.addOp(history.MethodQuery, "", history.OK, &history.Response{Results: []history.StepResult{readResult(event0)}}, read)
	h.addOp(history.MethodExecuteTx, tenantB, history.OK, &history.Response{}, emitOfEvent("ev_keep", eventB))
	h.commits = []streamCommit{
		{op: opStreamEmitA1, shard: shardA, events: []streamEventOf{{keepID, eventA1}}},
		{op: opStreamEmitA2, shard: shardA, events: []streamEventOf{{keepID, eventA2}}},
		{op: opStreamEmitNoTenant, shard: string(shardmap.GlobalID), events: []streamEventOf{{keepID, event0}}},
		{op: opStreamPurgeA, shard: shardA, more: []logentry.Mutation{purgeRange(t, keepID, tenantA)}},
		{op: opStreamEmitB, shard: "shard_2", events: []streamEventOf{{keepID, eventB}}},
	}
	return h
}

// wantStreamViolation fails the test unless vs has a violation of the
// invariant whose message holds says.
func wantStreamViolation(t *testing.T, vs []history.Violation, invariant, says string) {
	t.Helper()
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == invariant && strings.Contains(v.Message, says) }) {
		t.Fatalf("the checks reported %v, want a violation of %s that says %q", vs, invariant, says)
	}
}

func TestStreamChecksPassAHistoryThatKeepsTheirRules(t *testing.T) {
	if vs := goodStreamHistory(t).check(); len(vs) > 0 {
		t.Fatalf("the checks reported %v for a history that keeps their rules", vs)
	}
}

// TX-2: the entry of a batch appends the events of the batch, and an entry
// without a batch appends none.
func TestStreamChecksReportAnEntryThatAppendsOtherEvents(t *testing.T) {
	h := goodStreamHistory(t)
	other := eventA1
	other.Payload = logentry.NewEventBytes(loadEventBytes("order.created", workload.EventTag(9, 0)))
	h.commits[0].events[0].event = other
	vs := h.check()
	wantStreamViolation(t, vs, "TX-2", "does not append the event e1.0")
	wantStreamViolation(t, vs, "TX-2", "appends the event e9.0 to the Stream ev_keep, which no statement")

	h = goodStreamHistory(t)
	h.commits = append(h.commits, streamCommit{op: -1, shard: shardA, events: []streamEventOf{{keepID, eventOf(tenantA, 3, 9, 0, 1)}}})
	wantStreamViolation(t, h.check(), "TX-2", "has no batch, and appends 1 events, such as e9.0")
}

// TX-2: a PURGE TENANT or a TRUNCATE STREAM deletes the events of its tenant
// that entries before it appended.
func TestStreamChecksReportAPurgeThatKeepsEvents(t *testing.T) {
	h := goodStreamHistory(t)
	h.commits[3].more = nil
	h.ops[opStreamReadAfterPurge].Response = &history.Response{Results: []history.StepResult{readResult(eventA1, event0)}}
	vs := h.check()
	wantStreamViolation(t, vs, "TX-2", "and the Stream still holds the event e1.0")
	wantStreamViolation(t, vs, "TN-2", "reads the event e1.0 of the tenant tenant-a")
}

// TN-2 and TX-2: a read follows a PURGE TENANT when the purge committed at
// or before the commit of a batch that succeeded before the read started,
// also when the answer of the purge is lost. Such a read returns no event of
// the tenant that the purge deleted.
func TestStreamChecksReportAReadAfterAPurgeWhoseAnswerIsLost(t *testing.T) {
	h := goodStreamHistory(t)
	h.ops[opStreamPurgeA].Outcome, h.ops[opStreamPurgeA].Response = history.Unknown, nil
	h.ops[opStreamPurgeA].Invoked, h.ops[opStreamPurgeA].Ended = 9, 13
	// The emit of tenant B commits at LSN 5, after the purge at LSN 4, and
	// succeeds before the read starts.
	h.ops[opStreamEmitB].Invoked, h.ops[opStreamEmitB].Ended = 10, 11
	h.ops[opStreamReadAfterPurge].Response = &history.Response{Results: []history.StepResult{readResult(eventA1, event0)}}
	vs := h.check()
	wantStreamViolation(t, vs, "TN-2", "reads the event e1.0 of the tenant tenant-a, which the committed entry at LSN 1 appended before the PURGE TENANT of operation 5, committed at LSN 4")
	wantStreamViolation(t, vs, "TX-2", "reads the event e1.0, which the committed entry at LSN 4 of operation 5 deleted, and a batch that succeeded before the read started committed at LSN 5")
}

// TX-2: a read returns no event that a batch that succeeded before it
// deleted, and a read after the load returns each event that the Stream
// holds.
func TestStreamChecksReportAReadOfADeletedEvent(t *testing.T) {
	h := goodStreamHistory(t)
	// The read after the purge returns an event of the tenant: the purge
	// deleted it before the read started.
	h.ops[opStreamReadAfterPurge].Response = &history.Response{Results: []history.StepResult{readResult(event0, eventA2)}}
	vs := h.check()
	wantStreamViolation(t, vs, "TX-2", "reads the event e2.0, which the committed entry at LSN 4 of operation 5 deleted, and a batch that succeeded before the read started committed at LSN 4")

	// The read after the purge is the read of a life without load, after a
	// restart: it misses an event that the Stream holds.
	h = goodStreamHistory(t)
	h.ops, h.commits = h.ops[:opStreamEmitB], h.commits[:4]
	h.ops[opStreamReadAfterPurge].Request.Life = 1
	h.ops[opStreamReadAfterPurge].Response = &history.Response{Results: []history.StepResult{readResult()}}
	wantStreamViolation(t, h.check(), "TX-2", "does not return 1 events that the Stream holds from LSN 4 to LSN 4, such as the event e3.0")
}

// EV-1: the event IDs are unique, the sequence numbers grow, and a read and
// the answer of a commit give each event what its entry gives it.
func TestStreamChecksReportTheIdentifiersOfEvents(t *testing.T) {
	h := goodStreamHistory(t)
	h.commits[1].events[0].event.EventID = eventA1.EventID
	wantStreamViolation(t, h.check(), "EV-1", "has the event ID of the event e1.0")

	h = goodStreamHistory(t)
	h.commits[1].events[0].event.Seq = 1
	wantStreamViolation(t, h.check(), "EV-1", "has the sequence number 1, and an event of the same Stream and tenant of the committed entry at LSN 1 has 1")

	h = goodStreamHistory(t)
	changed := withEventType(eventA2, "order.paid")
	h.ops[opStreamReadA].Response = &history.Response{Results: []history.StepResult{readResult(eventA1, changed)}}
	wantStreamViolation(t, h.check(), "EV-1", "statement 0 of operation 3 reads the event e2.0 of the committed entry at LSN 2 with another type")

	h = goodStreamHistory(t)
	h.ops[opStreamEmitA2].Response.Emits[0].Seq = 7
	wantStreamViolation(t, h.check(), "EV-1", "gives its event e2.0 the event ID")
}

// EV-1 and EV-5: a Transaction that got the first answer of its key
// replayed sent no statements, and the checks give it the commit of the send
// of its key that sent them. When that commit ran across a rename, the
// events of the commit are those of its bound steps, and their parameters
// are those of the bound steps too, not those of the replayed Transaction.
func TestStreamChecksGiveAReplayedTransactionTheBoundStepsOfItsCommit(t *testing.T) {
	build := func(replayedEmits []history.EmitResult) *streamHistory {
		h := &streamHistory{t: t}
		emit := emitOfEvent("ev_keep", eventA1)
		given := []history.EmitResult{{EventID: EventIDText(eventA1.EventID), Seq: uint64(eventA1.Seq)}}
		sender := h.addOp(history.MethodTransaction, tenantA, history.OK, &history.Response{Emits: given}, emit)
		replayed := h.addOp(history.MethodTransaction, tenantA, history.OK, &history.Response{Replayed: true, Emits: replayedEmits})
		h.commits = []streamCommit{{op: sender, shard: shardA, events: []streamEventOf{{keepID, eventA1}}, sends: []int{replayed}, bound: []history.Step{emit}}}
		return h
	}
	if vs := build(nil).check(); len(vs) > 0 {
		t.Fatalf("the checks reported %v for a history that keeps their rules", vs)
	}
	wrong := []history.EmitResult{{EventID: EventIDText(eventA1.EventID), Seq: 7}}
	wantStreamViolation(t, build(wrong).check(), "EV-1", "the answer of operation 1 gives its event e1.0 the event ID")
}

// EV-9: a Stream holds at most max_bytes bytes on a shard, and at most
// max_bytes_per_tenant bytes of a tenant.
func TestStreamChecksReportAStreamOverItsLimits(t *testing.T) {
	spec, _ := workload.StreamSpecOf("ev_drop")
	big := func(tn string, seq uint64, m int64) logentry.StreamEvent {
		return eventOf(tn, seq, m, 0, int(spec.MaxSize/2))
	}
	h := &streamHistory{t: t}
	for k, e := range []logentry.StreamEvent{big("", 1, 1), big("", 2, 2), big(tenantA, 1, 3), big(tenantA, 2, 4)} {
		i := h.addOp(history.MethodExecuteTx, e.Tenant, history.OK, &history.Response{}, emitOfEvent("ev_drop", e))
		shard := shardmap.GlobalID
		if k >= 2 {
			shard = shardA
		}
		h.commits = append(h.commits, streamCommit{op: i, shard: string(shard), events: []streamEventOf{{limitID, e}}})
	}
	vs := h.check()
	held := 2 * checkcore.EventSize(big("", 1, 1))
	wantStreamViolation(t, vs, "EV-9", fmt.Sprintf("the Stream ev_drop holds %d bytes of events on the shard \"global\", more than its max_bytes of 1048576 bytes", held))
	wantStreamViolation(t, vs, "EV-9", fmt.Sprintf("the Stream ev_drop holds %d bytes of events of the tenant tenant-a, more than its max_bytes_per_tenant of 1048576 bytes", held))
}

// TN-1: the events of a batch with a tenant ID have its tenant, and a read
// with a tenant ID returns only events of its tenant.
func TestStreamChecksReportAnEventOfAnotherTenant(t *testing.T) {
	h := goodStreamHistory(t)
	h.commits[0].events[0].event.HasTenant, h.commits[0].events[0].event.Tenant = false, ""
	wantStreamViolation(t, h.check(), "TN-1", "appends the event e1.0 of no tenant, and the transaction has the tenant ID tenant-a")

	h = goodStreamHistory(t)
	h.ops[opStreamReadA].Response = &history.Response{Results: []history.StepResult{readResult(eventA1, eventA2, event0)}}
	wantStreamViolation(t, h.check(), "TN-1", "statement 0 of operation 3 with the tenant tenant-a reads the event e3.0 of no tenant")
}

// TX-2: the entry of a batch appends each event with the values of its
// typed columns: a column that an EMIT leaves out has its DEFAULT.
func TestStreamChecksReportAnEventWithOtherValuesOfItsColumns(t *testing.T) {
	n := catalog.Column{ID: 4, Name: "n", Type: types.Of(types.Int64), Default: &catalog.Expression{SQL: "1"}}
	cols := append(slices.Clone(workload.EventDecodeColumns), n)
	for _, value := range []int64{1, 2} {
		h := &streamHistory{t: t, tables: map[string]*catalog.Table{"ev_keep": sqlmodel.EventTable(catalog.ObjectID(keepID), catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: cols, MaxColumnID: 4}})}}
		e := eventOf(tenantA, 1, 1, 0, 10)
		data, err := codec.EncodeEventColumns(cols, []types.Value{types.StringValue("order.created"), types.BytesValue(workload.EventTag(1, 0) + strings.Repeat("x", 10)), types.Int64Value(value)})
		if err != nil {
			t.Fatal(err)
		}
		e.Payload = logentry.NewEventBytes(data)
		h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitOfEvent("ev_keep", eventOf(tenantA, 1, 1, 0, 10)))
		h.commits = []streamCommit{{op: 0, shard: shardA, events: []streamEventOf{{keepID, e}}}}
		vs := h.check()
		if value == 1 && len(vs) > 0 {
			t.Errorf("the checks reported %v for an event with the DEFAULT of the column that its EMIT leaves out", vs)
		}
		if value == 2 {
			wantStreamViolation(t, vs, "TX-2", "does not append the event e1.0")
		}
	}
}

// TX-2: a TRUNCATE STREAM after an EMIT of several rows in a batch deletes
// each event of the EMIT.
func TestStreamChecksReportATruncationThatKeepsARowOfAnEarlierEmit(t *testing.T) {
	e1, e2 := eventOf(tenantA, 1, 1, 0, 10), eventOf(tenantA, 2, 1, 1, 10)
	t1, p1 := EventText(e1)
	t2, p2 := EventText(e2)
	for _, keep := range []bool{false, true} {
		h := &streamHistory{t: t}
		h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{},
			history.Step{SQL: "EMIT INTO ev_keep (type, payload) VALUES ($p1, $p2), ($p3, $p4)", Params: []history.Value{history.StringValue(t1), history.BytesValue([]byte(p1)), history.StringValue(t2), history.BytesValue([]byte(p2))}},
			history.Step{SQL: "TRUNCATE STREAM ev_keep"},
		)
		events := []streamEventOf{{keepID, e1}, {keepID, e2}}
		more := []logentry.Mutation{logentry.TableDelete{Key: visiblePut(t, events[1], 1).Key}}
		if !keep {
			more = append(more, logentry.TableDelete{Key: visiblePut(t, events[0], 0).Key})
		}
		h.commits = []streamCommit{{op: 0, shard: shardA, events: events, more: more}}
		vs := h.check()
		if !keep && len(vs) > 0 {
			t.Errorf("the checks reported %v for a TRUNCATE STREAM that deletes each event of the EMIT before it", vs)
		}
		if keep {
			wantStreamViolation(t, vs, "TX-2", "has the EMIT 0 of the event e1.0 before the statement 1")
		}
	}
}

// TX-2: an EMIT with ON ROW ERROR SKIP appends the event of each row that
// it does not skip, and no event of a row that its answer skips.
func TestStreamChecksFollowTheRowsThatAnEmitSkips(t *testing.T) {
	typ, payload := EventText(eventA1)
	emit := history.Step{SQL: "EMIT INTO ev_keep (type, payload) VALUES ($p1, $p2), ($p3, $p4) ON ROW ERROR SKIP", Params: []history.Value{
		history.StringValue(typ), history.BytesValue([]byte(payload)), history.NullValue(), history.BytesValue([]byte(workload.EventTag(1, 1))),
	}}
	skipped := history.RowError{RowIndex: 1, Reason: "NOT_NULL_VIOLATION", Message: "the column type has NULL", Metadata: map[string]string{"column": "type"}}
	historyOf := func(errs []history.RowError, events ...streamEventOf) *streamHistory {
		h := &streamHistory{t: t}
		h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{Results: []history.StepResult{{ChangedCount: uint64(2 - len(errs)), RowErrors: errs}}}, emit)
		h.commits = []streamCommit{{op: 0, shard: shardA, events: events}}
		return h
	}
	if vs := historyOf([]history.RowError{skipped}, streamEventOf{keepID, eventA1}).check(); len(vs) > 0 {
		t.Fatalf("the checks reported %v for an EMIT that skips the row that fails", vs)
	}
	both := []history.RowError{{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "c"}}, skipped}
	wantStreamViolation(t, historyOf(both, streamEventOf{keepID, eventA1}).check(), "TX-2", "appends the event e1.0 of the input row 0 of its statement 0, which the answer of the statement skips")
	wantStreamViolation(t, historyOf([]history.RowError{skipped}).check(), "TX-2", "does not append the event e1.0")
}
