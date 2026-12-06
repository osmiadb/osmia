package harness

import (
	"bytes"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The checks of the Streams run on the history and the committed entries of
// a run on a server, as a part of CheckTransactions. They follow the events
// through the entries, in the commit order: the events that each entry
// appends to the Stream layer, and the keys of the index by sequence number,
// which make an event a part of its Stream. An event is in its Stream from
// the entry that puts its key of that index up to the entry that deletes the
// key, or a range that holds it: a delete of the oldest events, of the
// events that are too old, a TRUNCATE STREAM, or a PURGE TENANT. A read of a
// Stream reads that index, so the events that the index holds are the events
// that a read can return. The checks take the limits of each Stream from
// the load (loadStreams), and check that the entry that creates the Stream
// gives it these limits.
//
//   - TX-2: the committed entry of a batch appends exactly the events of the
//     EMIT statements and of the structured EmitMutations of the batch, with
//     their Streams, types, ordering keys, headers, and payloads. An entry
//     without a batch appends no event. After the entry of a TRUNCATE STREAM
//     or a PURGE TENANT, the Stream holds no event of its tenant, or of no
//     tenant, that an entry before it appended, or that an EMIT before it in
//     the batch emitted. An entry deletes no event of the Stream layer that
//     the index still holds. A read returns only the events of committed
//     entries, and no event that an entry of a batch that succeeded before
//     the read started deleted. A read in a life without load returns each
//     event that the Streams hold at the end of that life, and only events
//     that they held at its start.
//   - EV-1: no two committed events have the same event ID, and a read and
//     the answer of a commit give an event the ID, the sequence number, the
//     times, and the content that its entry gives it. The sequence numbers
//     of the events of a Stream and a tenant, and of a Stream and no tenant,
//     grow in the commit order.
//   - EV-9: after each committed entry, the events that a Stream holds on a
//     shard have at most its max_size bytes, and those of each tenant at
//     most its max_size_per_tenant. The size of an event is the bytes of its
//     payload, and of the name and the value of each header.
//   - TN-1: the events that the entry of a batch with a tenant ID appends
//     have that tenant, and those of a batch without one have no tenant. A
//     read with a tenant ID returns only events of that tenant.
//   - TN-2: a read that started after a PURGE TENANT succeeded, or in a
//     later life of the server, returns no event of its tenant that an entry
//     before the purge appended.
//
// The messages name the events by their tags (eventTag), and hold no
// payload.

// isStreamKey reports whether key is a key of the state of the Streams: of
// the kinds stream_event, stream_meta, and stream_end.
func isStreamKey(key []byte) bool {
	k, ok := keys.KindOf(key)
	return ok && (k == keys.StreamEvent || k == keys.StreamMeta || k == keys.StreamEnd)
}

// isStreamRange reports whether the range r deletes keys of the state of the
// Streams.
func isStreamRange(r logentry.TableDeleteRange) bool {
	for _, k := range []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd} {
		if bytes.Compare(r.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), r.Upper) < 0 {
			return true
		}
	}
	return false
}

// sameStream returns an error when d is not the definition that the
// statement s of the load gives its Stream.
func sameStream(s *syntax.CreateStream, d *catalog.Stream) error {
	name := s.Name.Name.Name
	spec, ok := streamSpecOf(name)
	if !ok {
		return fmt.Errorf("the load has no Stream %s", name)
	}
	if d == nil {
		return errors.New("the entry has no definition of the Stream")
	}
	want := catalog.Stream{ID: d.ID, Retention: catalog.RetentionLimits, OnFull: catalog.OnFullReject}
	if spec.workQueue {
		want.Retention = catalog.RetentionWorkQueue
	}
	if spec.dropOldest {
		want.OnFull = catalog.OnFullDropOldest
	}
	if spec.maxAge > 0 {
		want.HasMaxAge, want.MaxAgeMicros = true, spec.maxAge.Microseconds()
	}
	if spec.maxSize > 0 {
		want.HasMaxSize, want.MaxSizeBytes = true, spec.maxSize
	}
	if spec.maxSizePerTenant > 0 {
		want.HasMaxSizePerTenant, want.MaxSizePerTenantBytes = true, spec.maxSizePerTenant
	}
	if *d != want {
		return fmt.Errorf("the definition has the settings %+v, and the statement gives %+v", *d, want)
	}
	return nil
}

// committedEvent is an event that a committed entry appended to a Stream of
// the Stream layer of a shard.
type committedEvent struct {
	event  logentry.StreamEvent
	stream logentry.StreamID
	shard  string
	pos    uint64
	lsn    logentry.LSN
	// heldAt is the LSN of the entry that put the key of the event in the
	// index by sequence number, and removedAt that of the entry that deleted
	// it, or 0. removedBy is the operation of the batch of that entry, or -1.
	heldAt, removedAt logentry.LSN
	removedBy         int
}

// tag returns the tag of the event, which begins its payload, for the
// messages.
func (e *committedEvent) tag() string { return payloadTag(e.event.Payload) }

// payloadTag returns the tag at the start of a payload of the load, or a
// description of a payload without one.
func payloadTag(p []byte) string {
	if i := bytes.IndexByte(p, ';'); i > 0 && i < 32 {
		return string(p[:i])
	}
	return fmt.Sprintf("<a payload of %d bytes without a tag>", len(p))
}

// heldAtLSN reports whether the index held the event at lsn.
func (e *committedEvent) heldAtLSN(lsn logentry.LSN) bool {
	return e.heldAt != 0 && e.heldAt <= lsn && (e.removedAt == 0 || lsn < e.removedAt)
}

// eventSize returns the size of the event e that the limits of a Stream
// count: the bytes of its payload, and of the name and the value of each of
// its headers.
func eventSize(e logentry.StreamEvent) uint64 {
	n := uint64(len(e.Payload))
	for _, h := range e.Headers {
		n += uint64(len(h.Name) + len(h.Value))
	}
	return n
}

// eventPlace is a position of a Stream of the Stream layer of a shard.
type eventPlace struct {
	shard  string
	stream logentry.StreamID
	pos    uint64
}

// heldScope is the events that a Stream holds on a shard: all of them, or
// those of one tenant, or of no tenant, when tenant is true.
type heldScope struct {
	shard     string
	stream    logentry.StreamID
	tenant    bool
	hasTenant bool
	id        string
}

// seqScope is the events of a Stream and a tenant, or of a Stream and no
// tenant, whose sequence numbers grow in the commit order.
type seqScope struct {
	stream    logentry.StreamID
	hasTenant bool
	tenant    string
}

// seqAt is the sequence number of an event and the LSN of its entry.
type seqAt struct {
	seq uint64
	lsn logentry.LSN
}

// streamChecker holds what the checks of the Streams have read of the
// committed entries so far.
type streamChecker struct {
	// names holds the name of each Stream that a committed entry created.
	names map[logentry.StreamID]string
	// byID holds each committed event by its event ID, and at by its place.
	byID map[[16]byte]*committedEvent
	at   map[eventPlace]*committedEvent
	// held holds the event of each key of the index by sequence number that
	// each shard holds, and bytes the bytes of the events of each scope.
	held  map[string]map[string]*committedEvent
	bytes map[heldScope]uint64
	// lastSeq holds the last event of each scope of the sequence numbers.
	lastSeq map[seqScope]seqAt
	// appended holds the events that each committed entry appended, in the
	// order of the entry.
	appended map[logentry.LSN][]*committedEvent
	// lastLSN is the LSN of the last commit.
	lastLSN logentry.LSN
}

func newStreamChecker() *streamChecker {
	return &streamChecker{
		names: map[logentry.StreamID]string{}, byID: map[[16]byte]*committedEvent{}, at: map[eventPlace]*committedEvent{},
		held: map[string]map[string]*committedEvent{}, bytes: map[heldScope]uint64{}, lastSeq: map[seqScope]seqAt{},
		appended: map[logentry.LSN][]*committedEvent{},
	}
}

// wantEvent is an event that a batch emits, as its statements and its
// EmitMutations give it. step is the statement of an EMIT, or -1 for an
// EmitMutation.
type wantEvent struct {
	stream      string
	typ         string
	hasKey      bool
	orderingKey string
	headers     string
	payload     string
	step        int
}

// eventContent returns the content of the event e of the Stream name in the
// form of a wantEvent, without its step.
func eventContent(name string, e logentry.StreamEvent) wantEvent {
	w := wantEvent{stream: name, typ: e.Type, hasKey: e.HasOrderingKey, orderingKey: e.OrderingKey, payload: string(e.Payload), step: -1}
	m := map[string]string{}
	for _, h := range e.Headers {
		m[h.Name] = h.Value
	}
	w.headers = headersText(m)
	return w
}

// headersText returns the headers m in one form for each set of headers.
func headersText(m map[string]string) string {
	var b strings.Builder
	for _, name := range slices.Sorted(maps.Keys(m)) {
		fmt.Fprintf(&b, "%q=%q;", name, m[name])
	}
	return b.String()
}

// truncation is a TRUNCATE STREAM or a PURGE TENANT of a batch: the
// statement, and the events that it deletes: of the Stream stream, or of
// every Stream when stream is "", of the tenant, or of no tenant when
// hasTenant is false.
type truncation struct {
	step      int
	stream    string
	hasTenant bool
	tenant    string
}

// covers reports whether the truncation deletes the events of the Stream
// name with the tenant of e.
func (t truncation) covers(name string, e logentry.StreamEvent) bool {
	return (t.stream == "" || t.stream == name) && e.HasTenant == t.hasTenant && (!t.hasTenant || e.Tenant == t.tenant)
}

// batchEvents returns the events that the statements and the EmitMutations
// of operation i emit, in their order, and the truncations of its
// statements. It returns an error that wraps errNotRun for an EMIT of a form
// that the load does not send.
func (c *txChecker) batchEvents(i int) ([]wantEvent, []truncation, error) {
	op := c.ops[i]
	var out []wantEvent
	var cuts []truncation
	for j, s := range c.statements[i] {
		params := op.Request.Steps[j].Params
		switch s := s.(type) {
		case *syntax.Emit:
			w, err := emitOf(s, params)
			if err != nil {
				return nil, nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
			}
			w.step = j
			out = append(out, w)
		case *syntax.TruncateStream:
			t := truncation{step: j, stream: s.Stream.Name.Name}
			switch {
			case s.NoTenant:
			case s.Tenant != nil:
				tn, err := statementTenant(s.Tenant, params, op.Request.Tenant)
				if err != nil {
					// The batch cannot commit: the check of the entry reports
					// it.
					continue
				}
				t.hasTenant, t.tenant = true, tn
			case op.Request.Tenant != "":
				t.hasTenant, t.tenant = true, op.Request.Tenant
			}
			cuts = append(cuts, t)
		case *syntax.PurgeTenant:
			tn, err := statementTenant(s.Tenant, params, op.Request.Tenant)
			if err != nil {
				continue
			}
			cuts = append(cuts, truncation{step: j, hasTenant: true, tenant: tn})
		}
	}
	for _, e := range op.Request.Emits {
		out = append(out, wantEvent{stream: e.Stream, typ: e.Type, hasKey: e.OrderingKey != "", orderingKey: e.OrderingKey, headers: headersText(e.Headers), payload: string(e.Payload), step: -1})
	}
	return out, cuts, nil
}

// emitOf returns the event of the EMIT s with the parameters params. The
// load writes each clause of an EMIT with a parameter, and the names of the
// headers with literals.
func emitOf(s *syntax.Emit, params []Value) (wantEvent, error) {
	if s.From != nil || s.Visibility != nil || s.Returning != nil {
		return wantEvent{}, notRunForm("an EMIT with FROM, VISIBLE, or RETURNING")
	}
	text := func(e syntax.Expr, what string) (string, bool, error) {
		p, ok := e.(*syntax.Param)
		if !ok || p.Index >= len(params) {
			return "", false, notRunForm("the %s of an EMIT that is not a parameter", what)
		}
		v := params[p.Index]
		switch {
		case v.isNull():
			return "", false, nil
		case v.String != nil:
			return *v.String, true, nil
		case v.Bytes != nil:
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return "", false, fmt.Errorf("the %s of an EMIT: %w", what, err)
			}
			return string(b), true, nil
		}
		return "", false, notRunForm("the %s of an EMIT of the kind %s", what, v.kind())
	}
	w := wantEvent{stream: s.Stream.Name.Name, step: -1}
	var err error
	if w.typ, _, err = text(s.Type, "TYPE"); err != nil {
		return wantEvent{}, err
	}
	if s.OrderingKey != nil {
		if w.orderingKey, w.hasKey, err = text(s.OrderingKey, "ORDERING KEY"); err != nil {
			return wantEvent{}, err
		}
	}
	headers := map[string]string{}
	for _, h := range s.Headers {
		if headers[h.Name.Text], _, err = text(h.Value, "header"); err != nil {
			return wantEvent{}, err
		}
	}
	w.headers = headersText(headers)
	if w.payload, _, err = text(s.Payload, "PAYLOAD"); err != nil {
		return wantEvent{}, err
	}
	return w, nil
}

// applyEvents applies the mutations ch.events of the committed entry at lsn
// to the Streams of the checks, and checks the events of the entry. i is the
// operation of the batch of the entry, or -1 for an entry without a batch.
// It returns an error for an entry that the checks cannot read.
func (c *txChecker) applyEvents(lsn logentry.LSN, i int, ch *entryChanges) error {
	sc := c.streams
	sc.lastLSN = lsn
	for name, id := range ch.streamNames {
		sc.names[logentry.StreamID(id)] = name
	}
	if len(ch.events) == 0 && i < 0 {
		return nil
	}
	shard := c.shardOf[lsn]
	var appended []*committedEvent
	for _, m := range ch.events {
		a, ok := m.(logentry.StreamAppend)
		if !ok {
			continue
		}
		for k, data := range a.Events {
			ev, err := logentry.DecodeStreamEvent(data)
			if err != nil {
				return fmt.Errorf("the committed entry at LSN %d appends an event that does not decode: %w", lsn, err)
			}
			ce := &committedEvent{event: ev, stream: a.Stream, shard: shard, pos: a.Position + uint64(k), lsn: lsn, removedBy: -1}
			appended = append(appended, ce)
			sc.at[eventPlace{shard: shard, stream: a.Stream, pos: ce.pos}] = ce
		}
	}
	sc.appended[lsn] = appended
	for _, ce := range appended {
		c.checkNewEvent(ce)
	}
	touched := map[heldScope]bool{}
	for _, m := range ch.events {
		switch m := m.(type) {
		case logentry.TablePut:
			if err := c.putEventKey(lsn, i, shard, m, touched); err != nil {
				return err
			}
		case logentry.TableDelete:
			if ce := sc.held[shard][string(m.Key)]; ce != nil {
				sc.release(ce, string(m.Key), lsn, i, touched)
			}
		case logentry.TableDeleteRange:
			span := keyspace.Span{Start: m.Lower, End: m.Upper}
			for _, key := range slices.Sorted(maps.Keys(sc.held[shard])) {
				if span.Contains([]byte(key)) {
					sc.release(sc.held[shard][key], key, lsn, i, touched)
				}
			}
		case logentry.StreamDelete:
			for key, ce := range sc.held[shard] {
				if ce.stream != m.Stream {
					continue
				}
				if m.Drop || slices.ContainsFunc(m.Ranges, func(r logentry.StreamPosRange) bool { return r.Start <= ce.pos && ce.pos < r.End }) {
					c.add("TX-2", "the committed entry at LSN %d deletes the event %s at position %d of stream %d of the Stream layer of the shard %q, and the index holds its key %x", lsn, ce.tag(), ce.pos, ce.stream, shard, key)
				}
			}
		}
	}
	c.checkLimits(lsn, touched)
	if i < 0 {
		if len(appended) > 0 {
			c.add("TX-2", "the committed entry at LSN %d has no batch, and appends %d events, such as %s, which only a batch emits", lsn, len(appended), appended[0].tag())
		}
		return nil
	}
	return c.checkBatchEvents(lsn, i, appended)
}

// putEventKey applies the write m of a key of the Streams of the entry at
// lsn of operation i on the shard: a key of the index by sequence number
// makes the event at its position a part of its Stream.
func (c *txChecker) putEventKey(lsn logentry.LSN, i int, shard string, m logentry.TablePut, touched map[heldScope]bool) error {
	sc := c.streams
	k, ok := keys.KindOf(m.Key)
	if !ok || k != keys.StreamEvent {
		return nil
	}
	stream, _, seq, err := keyspace.DecodeStreamBySeqKey(m.Key)
	if err != nil {
		// Another key of the kind: of the index by time, or of the counts.
		return nil
	}
	v, err := keyspace.DecodeStreamBySeqValue(m.Value)
	if err != nil {
		c.add("TX-2", "the committed entry at LSN %d writes the key %x of the index by sequence number with a value that does not decode: %v", lsn, m.Key, err)
		return nil
	}
	if old := sc.held[shard][string(m.Key)]; old != nil {
		sc.release(old, string(m.Key), lsn, i, touched)
	}
	ce := sc.at[eventPlace{shard: shard, stream: logentry.StreamID(stream), pos: v.Pos}]
	switch {
	case ce == nil:
		c.add("TX-2", "the committed entry at LSN %d writes the key %x of the index by sequence number, which names the position %d of stream %d of the shard %q, where no entry appended an event", lsn, m.Key, v.Pos, stream, shard)
		return nil
	case ce.event.Seq != seq:
		c.add("TX-2", "the committed entry at LSN %d writes the key of the index by sequence number of the sequence number %d, which names the event %s with the sequence number %d", lsn, seq, ce.tag(), ce.event.Seq)
	}
	if ce.heldAt != 0 {
		c.add("TX-2", "the committed entry at LSN %d writes a key of the index by sequence number of the event %s, which the entry at LSN %d already wrote", lsn, ce.tag(), ce.heldAt)
		return nil
	}
	if sc.held[shard] == nil {
		sc.held[shard] = map[string]*committedEvent{}
	}
	sc.held[shard][string(m.Key)] = ce
	ce.heldAt = lsn
	for _, s := range scopesOf(ce) {
		sc.bytes[s] += eventSize(ce.event)
		touched[s] = true
	}
	return nil
}

// release removes the event ce of the key key from the index at the entry at
// lsn of operation i.
func (sc *streamChecker) release(ce *committedEvent, key string, lsn logentry.LSN, i int, touched map[heldScope]bool) {
	delete(sc.held[ce.shard], key)
	ce.removedAt, ce.removedBy = lsn, i
	for _, s := range scopesOf(ce) {
		sc.bytes[s] -= eventSize(ce.event)
		touched[s] = true
	}
}

// scopesOf returns the scopes of the limits that the event ce counts in:
// its Stream on its shard, and its tenant there.
func scopesOf(ce *committedEvent) []heldScope {
	return []heldScope{
		{shard: ce.shard, stream: ce.stream},
		{shard: ce.shard, stream: ce.stream, tenant: true, hasTenant: ce.event.HasTenant, id: ce.event.Tenant},
	}
}

// checkNewEvent checks EV-1 on the event ce that an entry appended: its
// event ID is new, and its sequence number is after that of each event of
// its Stream and its tenant before it.
func (c *txChecker) checkNewEvent(ce *committedEvent) {
	sc := c.streams
	if prev, dup := sc.byID[ce.event.EventID]; dup {
		c.add("EV-1", "the event %s of the committed entry at LSN %d has the event ID of the event %s of the committed entry at LSN %d", ce.tag(), ce.lsn, prev.tag(), prev.lsn)
	} else {
		sc.byID[ce.event.EventID] = ce
	}
	s := seqScope{stream: ce.stream, hasTenant: ce.event.HasTenant, tenant: ce.event.Tenant}
	if last, ok := sc.lastSeq[s]; ok && ce.event.Seq <= last.seq {
		c.add("EV-1", "the event %s of stream %d, %s, of the committed entry at LSN %d has the sequence number %d, and an event of the same Stream and tenant of the committed entry at LSN %d has %d", ce.tag(), ce.stream, describeTenant(ce.event.HasTenant, ce.event.Tenant), ce.lsn, ce.event.Seq, last.lsn, last.seq)
	}
	if last, ok := sc.lastSeq[s]; !ok || ce.event.Seq > last.seq {
		sc.lastSeq[s] = seqAt{seq: ce.event.Seq, lsn: ce.lsn}
	}
}

// describeTenant returns the tenant of an event for a message.
func describeTenant(has bool, tn string) string {
	if !has {
		return "of no tenant"
	}
	return "of the tenant " + tn
}

// checkLimits checks EV-9 on the scopes touched after the entry at lsn.
func (c *txChecker) checkLimits(lsn logentry.LSN, touched map[heldScope]bool) {
	sc := c.streams
	for _, s := range slices.SortedFunc(maps.Keys(touched), func(a, b heldScope) int {
		return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
	}) {
		spec, ok := streamSpecOf(sc.names[s.stream])
		if !ok {
			continue
		}
		n := sc.bytes[s]
		switch {
		case !s.tenant && spec.maxSize > 0 && n > spec.maxSize:
			c.add("EV-9", "after the committed entry at LSN %d, the Stream %s holds %d bytes of events on the shard %q, more than its max_size of %d bytes", lsn, spec.name, n, s.shard, spec.maxSize)
		case s.tenant && s.hasTenant && spec.maxSizePerTenant > 0 && n > spec.maxSizePerTenant:
			c.add("EV-9", "after the committed entry at LSN %d, the Stream %s holds %d bytes of events of the tenant %s, more than its max_size_per_tenant of %d bytes", lsn, spec.name, n, s.id, spec.maxSizePerTenant)
		}
	}
}

// checkBatchEvents checks the events appended, which the committed entry at
// lsn of operation i appended, against the statements and the EmitMutations
// of the batch: TX-2 for the events and the truncations, and TN-1 for the
// tenants of the events.
func (c *txChecker) checkBatchEvents(lsn logentry.LSN, i int, appended []*committedEvent) error {
	sc := c.streams
	op := c.ops[i]
	add := func(invariant, format string, args ...any) {
		c.add(invariant, "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	want, cuts, err := c.batchEvents(i)
	if err != nil {
		return err
	}
	got := map[wantEvent][]*committedEvent{}
	for _, ce := range appended {
		w := eventContent(sc.names[ce.stream], ce.event)
		got[w] = append(got[w], ce)
		if ce.event.HasTenant != (op.Request.Tenant != "") || ce.event.Tenant != op.Request.Tenant {
			add("TN-1", "appends the event %s %s, and the transaction has %s", ce.tag(), describeTenant(ce.event.HasTenant, ce.event.Tenant), describeTxTenant(op.Request.Tenant))
		}
	}
	// byStep holds the event of each EMIT of the batch.
	byStep := map[int]*committedEvent{}
	for _, w := range want {
		key := w
		key.step = -1
		if len(got[key]) == 0 {
			add("TX-2", "does not append the event %s that its batch emits to the Stream %s", payloadTag([]byte(w.payload)), w.stream)
			continue
		}
		if w.step >= 0 {
			byStep[w.step] = got[key][0]
		}
		got[key] = got[key][1:]
	}
	for _, w := range slices.SortedFunc(maps.Keys(got), func(a, b wantEvent) int { return strings.Compare(a.payload, b.payload) }) {
		for _, ce := range got[w] {
			add("TX-2", "appends the event %s to the Stream %s, which no statement and no EmitMutation of its batch emits", ce.tag(), w.stream)
		}
	}
	for _, t := range cuts {
		for _, held := range sc.held {
			for _, ce := range held {
				if ce.lsn < lsn && t.covers(sc.names[ce.stream], ce.event) {
					add("TX-2", "has the statement %d, which deletes the events of the Stream %s %s, and the Stream still holds the event %s of the committed entry at LSN %d", t.step, sc.names[ce.stream], describeTenant(t.hasTenant, t.tenant), ce.tag(), ce.lsn)
				}
			}
		}
		for step, ce := range byStep {
			if step < t.step && ce.heldAt != 0 && ce.removedAt == 0 && t.covers(sc.names[ce.stream], ce.event) {
				add("TX-2", "has the EMIT %d of the event %s before the statement %d, which deletes the events of the Stream %s %s, and the Stream holds the event after the entry", step, ce.tag(), t.step, sc.names[ce.stream], describeTenant(t.hasTenant, t.tenant))
			}
		}
	}
	return nil
}

// checkEmitResults checks EV-1 on the answers of the requests that emitted
// events and succeeded: each event ID and sequence number that the answer
// gives is that of the event of the commit of the request. The answer of a
// batch gives its EmitMutations, and the answer of a Transaction each of its
// events, in the order of its statements.
func (c *txChecker) checkEmitResults() error {
	sc := c.streams
	for i, op := range c.ops {
		if op.Outcome != OK || op.Response == nil || len(op.Response.Emits) == 0 {
			continue
		}
		at := c.committed[i]
		if len(at) != 1 {
			continue
		}
		// A replayed Transaction sent no statements: the send of its key that
		// committed sent them.
		want, _, err := c.batchEvents(c.commitOp[at[0]])
		if err != nil {
			return err
		}
		if op.Request.Method == MethodExecuteTx {
			want = slices.DeleteFunc(want, func(w wantEvent) bool { return w.step >= 0 })
		}
		if len(want) != len(op.Response.Emits) {
			c.add("EV-1", "operation %d emitted %d events, and its answer gives %d", op.ID, len(want), len(op.Response.Emits))
			continue
		}
		for k, w := range want {
			idx := slices.IndexFunc(sc.appended[at[0]], func(ce *committedEvent) bool { return string(ce.event.Payload) == w.payload })
			if idx < 0 {
				// The check of the entry reports the missing event.
				continue
			}
			ce, got := sc.appended[at[0]][idx], op.Response.Emits[k]
			if id := eventIDText(ce.event.EventID); got.EventID != id || got.Seq != ce.event.Seq {
				c.add("EV-1", "the answer of operation %d gives its event %s the event ID %s and the sequence number %d, and the committed entry at LSN %d gives it %s and %d", op.ID, ce.tag(), got.EventID, got.Seq, at[0], id, ce.event.Seq)
			}
		}
	}
	return nil
}

// eventIDText returns the event ID id in the standard form of a UUID.
func eventIDText(id [16]byte) string {
	h := hex.EncodeToString(id[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// streamRead returns the name of the Stream that the statement s reads, and
// whether it is a read of a Stream of the load.
func streamRead(s syntax.Statement) (string, bool) {
	q, ok := s.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || q.Selects[0].From == nil {
		return "", false
	}
	name, _, err := fromName(q.Selects[0].From.First)
	if err != nil || !isStreamName(name) {
		return "", false
	}
	return name, true
}

// readEvent is an event that a read returned.
type readEvent struct {
	id        string
	seq       uint64
	emitted   int64
	visible   int64
	typ       string
	hasTenant bool
	tenant    string
	hasKey    bool
	key       string
	hasName   bool
	headers   string
	payload   string
}

// readEvents returns the events of the result res of a read of a Stream.
func readEvents(res StepResult) ([]readEvent, error) {
	col := func(name string) int {
		return slices.IndexFunc(res.Columns, func(c Column) bool { return c.Name == name })
	}
	idx := map[string]int{}
	for _, name := range []string{"event_id", "seq", "emitted_at", "visible_at", "type", "tenant", "ordering_key", "name", "headers", "payload"} {
		if idx[name] = col(name); idx[name] < 0 {
			return nil, fmt.Errorf("the result has no column %s", name)
		}
	}
	optional := func(v Value) (bool, string, error) {
		switch {
		case v.isNull():
			return false, "", nil
		case v.String != nil:
			return true, *v.String, nil
		}
		return false, "", fmt.Errorf("a value of the kind %s in place of a Nullable(STRING)", v.kind())
	}
	micros := func(v Value) (int64, error) {
		if v.Timestamp == nil {
			return 0, fmt.Errorf("a value of the kind %s in place of a TIMESTAMP", v.kind())
		}
		t, err := parseTimestamp(*v.Timestamp)
		if err != nil {
			return 0, err
		}
		return t.UnixMicro(), nil
	}
	var out []readEvent
	for _, row := range res.Rows {
		var e readEvent
		get := func(name string) Value { return row[idx[name]] }
		if v := get("event_id"); v.UUID != nil {
			id, perr := uuidvalue.Parse(*v.UUID)
			if perr != nil {
				return nil, perr
			}
			e.id = eventIDText(id)
		} else {
			return nil, errors.New("the event_id is not a UUID")
		}
		if v := get("seq"); v.Uint64 != nil {
			e.seq = *v.Uint64
		} else {
			return nil, errors.New("the seq is not a UINT64")
		}
		var err error
		if e.emitted, err = micros(get("emitted_at")); err != nil {
			return nil, err
		}
		if e.visible, err = micros(get("visible_at")); err != nil {
			return nil, err
		}
		if v := get("type"); v.String != nil {
			e.typ = *v.String
		} else {
			return nil, errors.New("the type is not a STRING")
		}
		if e.hasTenant, e.tenant, err = optional(get("tenant")); err != nil {
			return nil, err
		}
		if e.hasKey, e.key, err = optional(get("ordering_key")); err != nil {
			return nil, err
		}
		if e.hasName, _, err = optional(get("name")); err != nil {
			return nil, err
		}
		v := get("headers")
		if v.JSON == nil {
			return nil, errors.New("the headers are not JSON")
		}
		var headers map[string]string
		if err := json.Unmarshal([]byte(*v.JSON), &headers); err != nil {
			return nil, fmt.Errorf("the headers: %w", err)
		}
		e.headers = headersText(headers)
		if v := get("payload"); v.Bytes != nil {
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return nil, err
			}
			e.payload = string(b)
		} else {
			return nil, errors.New("the payload is not BYTES")
		}
		out = append(out, e)
	}
	return out, nil
}

// sameEvent reports how the event e that a read returned differs from the
// committed event ce, or "".
func sameEvent(e readEvent, ce *committedEvent) string {
	ev := ce.event
	headers := map[string]string{}
	for _, h := range ev.Headers {
		headers[h.Name] = h.Value
	}
	switch {
	case e.seq != ev.Seq:
		return fmt.Sprintf("the sequence number %d, and its entry gives it %d", e.seq, ev.Seq)
	case e.emitted != ev.EmittedAt || e.visible != ev.VisibleAt:
		return fmt.Sprintf("the emitted_at %d and the visible_at %d, and its entry gives it %d and %d", e.emitted, e.visible, ev.EmittedAt, ev.VisibleAt)
	case e.typ != ev.Type, e.hasKey != ev.HasOrderingKey, e.key != ev.OrderingKey, e.hasName != ev.HasName,
		e.headers != headersText(headers), e.payload != string(ev.Payload):
		return "another type, ordering key, name, headers, or payload than its entry gives it"
	case e.hasTenant != ev.HasTenant || e.tenant != ev.Tenant:
		return fmt.Sprintf("%s, and its entry gives it %s", describeTenant(e.hasTenant, e.tenant), describeTenant(ev.HasTenant, ev.Tenant))
	}
	return ""
}

// checkStreamReads checks the reads of the Streams that the server answered.
func (c *txChecker) checkStreamReads() error {
	sc := c.streams
	purges := c.purges()
	quiet := c.quietLives()
	for i, op := range c.ops {
		res := results(op)
		for j, s := range c.statements[i] {
			name, ok := streamRead(s)
			if !ok || j >= len(res) || op.Outcome != OK {
				continue
			}
			read, err := readEvents(res[j])
			if err != nil {
				c.add("", "statement %d of operation %d reads the Stream %s, and its result is not events: %v", j, op.ID, name, err)
				continue
			}
			c.checkReadOrder(i, j, name, read)
			seen := map[*committedEvent]bool{}
			for _, e := range read {
				id, perr := uuidvalue.Parse(e.id)
				if perr != nil {
					return perr
				}
				ce := sc.byID[id]
				if ce == nil {
					c.add("TX-2", "statement %d of operation %d reads the event %s of the Stream %s, which no committed entry appends", j, op.ID, payloadTag([]byte(e.payload)), name)
					continue
				}
				seen[ce] = true
				if diff := sameEvent(e, ce); diff != "" {
					c.add("EV-1", "statement %d of operation %d reads the event %s of the committed entry at LSN %d with %s", j, op.ID, ce.tag(), ce.lsn, diff)
				}
				if sc.names[ce.stream] != name {
					c.add("TX-2", "statement %d of operation %d reads the Stream %s, and returns the event %s of the Stream %s", j, op.ID, name, ce.tag(), sc.names[ce.stream])
				}
				if tn := op.Request.Tenant; tn != "" && (!ce.event.HasTenant || ce.event.Tenant != tn) {
					c.add("TN-1", "statement %d of operation %d with the tenant %s reads the event %s %s", j, op.ID, tn, ce.tag(), describeTenant(ce.event.HasTenant, ce.event.Tenant))
				}
				for _, p := range purges {
					follows := c.ops[p.op].Request.Life < op.Request.Life || c.succeededBefore(p.op, op.Invoked)
					if follows && ce.event.HasTenant && ce.event.Tenant == p.tenant && ce.lsn < p.lsn {
						c.add("TN-2", "statement %d of operation %d reads the event %s of the tenant %s, which the committed entry at LSN %d appended before the PURGE TENANT of operation %d, committed at LSN %d", j, op.ID, ce.tag(), p.tenant, ce.lsn, c.ops[p.op].ID, p.lsn)
						break
					}
				}
				if ce.removedBy >= 0 && ce.removedAt > 0 && c.succeededBefore(ce.removedBy, op.Invoked) {
					c.add("TX-2", "statement %d of operation %d reads the event %s, which the committed entry at LSN %d of operation %d deleted before the read started", j, op.ID, ce.tag(), ce.removedAt, c.ops[ce.removedBy].ID)
				}
			}
			if lo, hi, ok := quiet(op.Request.Life); ok && len(res[j].Rows) == len(read) && len(op.Request.Steps[j].Params) == 0 {
				c.checkQuietRead(i, j, name, seen, lo, hi)
			}
		}
	}
	return nil
}

// succeededBefore reports whether the batch of operation i, or a send of its
// idempotency key, succeeded before the event at the index at of the history,
// with its one commit.
func (c *txChecker) succeededBefore(i, at int) bool {
	if len(c.committed[i]) != 1 {
		return false
	}
	for _, j := range c.sends(i) {
		if c.ops[j].Outcome == OK && c.ops[j].Ended >= 0 && c.ops[j].Ended < at {
			return true
		}
	}
	return false
}

// checkReadOrder checks the read statement j of operation i of the Stream
// name: with ORDER BY seq, the events come in the order of their sequence
// numbers, and with WHERE seq >= ?, each has a sequence number from the
// parameter. Another read is a violation of TX-3.
func (c *txChecker) checkReadOrder(i, j int, name string, read []readEvent) {
	op := c.ops[i]
	q := c.statements[i][j].(*syntax.Query)
	if len(q.OrderBy) > 0 {
		for k := 1; k < len(read); k++ {
			if read[k].seq < read[k-1].seq {
				c.add("TX-3", "statement %d of operation %d reads the Stream %s with ORDER BY seq, and returns the sequence number %d after %d", j, op.ID, name, read[k].seq, read[k-1].seq)
				break
			}
		}
	}
	if params := op.Request.Steps[j].Params; len(params) == 1 && params[0].Uint64 != nil {
		for _, e := range read {
			if e.seq < *params[0].Uint64 {
				c.add("TX-3", "statement %d of operation %d reads the events of the Stream %s from the sequence number %d, and returns the sequence number %d", j, op.ID, name, *params[0].Uint64, e.seq)
				break
			}
		}
	}
}

// quietLives returns the function that gives the LSNs of the commits around
// a life of the server without load: lo is the LSN of the last commit of a
// batch of an earlier life, and hi the LSN before the first commit of a
// batch of a later life, or the last LSN. Only entries without a batch,
// which delete events and append none, commit between lo and hi. ok is
// false for a life with load.
func (c *txChecker) quietLives() func(life int) (lo, hi logentry.LSN, ok bool) {
	loaded := map[int]bool{}
	for _, op := range c.ops {
		if op.Request.Method != MethodQuery {
			loaded[op.Request.Life] = true
		}
	}
	return func(life int) (lo, hi logentry.LSN, ok bool) {
		if loaded[life] {
			return 0, 0, false
		}
		hi = c.streams.lastLSN
		for _, lsn := range c.lsns {
			i, ok := c.commitOp[lsn]
			if !ok {
				continue
			}
			switch l := c.ops[i].Request.Life; {
			case l < life:
				lo = max(lo, lsn)
			case l > life:
				hi = min(hi, lsn-1)
			}
		}
		return lo, hi, true
	}
}

// checkQuietRead checks the read statement j of operation i of the whole
// Stream name, in a life without load whose commits are from lo to hi, which
// returned the events seen: TX-2 holds when the read returns each event of
// its tenant that the Stream holds at hi, and only events that it held at
// lo. Between them, the entries only delete events.
func (c *txChecker) checkQuietRead(i, j int, name string, seen map[*committedEvent]bool, lo, hi logentry.LSN) {
	sc := c.streams
	op := c.ops[i]
	inScope := func(ce *committedEvent) bool {
		return sc.names[ce.stream] == name && (op.Request.Tenant == "" || ce.event.HasTenant && ce.event.Tenant == op.Request.Tenant)
	}
	var missing []*committedEvent
	for _, ce := range sc.byID {
		if inScope(ce) && ce.heldAtLSN(hi) && !seen[ce] {
			missing = append(missing, ce)
		}
	}
	if len(missing) > 0 {
		slices.SortFunc(missing, func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) })
		c.add("TX-2", "statement %d of operation %d reads the Stream %s %s after the load, and does not return %d events that the Stream holds at LSN %d, such as the event %s of the committed entry at LSN %d", j, op.ID, name, describeReadTenant(op.Request.Tenant), len(missing), hi, missing[0].tag(), missing[0].lsn)
	}
	for _, ce := range slices.SortedFunc(maps.Keys(seen), func(a, b *committedEvent) int { return strings.Compare(a.tag(), b.tag()) }) {
		if inScope(ce) && !ce.heldAtLSN(lo) {
			c.add("TX-2", "statement %d of operation %d reads the Stream %s after the load, and returns the event %s of the committed entry at LSN %d, which the Stream does not hold at LSN %d", j, op.ID, name, ce.tag(), ce.lsn, lo)
		}
	}
}

// describeTxTenant returns the tenant ID tn of a transaction, or "" for
// none, for a message.
func describeTxTenant(tn string) string {
	if tn == "" {
		return "no tenant ID"
	}
	return "the tenant ID " + tn
}

// describeReadTenant returns the tenant of a read for a message.
func describeReadTenant(tn string) string {
	if tn == "" {
		return "of every tenant"
	}
	return "of the tenant " + tn
}
