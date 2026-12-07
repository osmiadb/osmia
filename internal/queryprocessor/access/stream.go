package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The events of a Stream are not keys of the transaction. An EMIT gives its
// event to the transaction as an operation on the Stream, which the
// Adjudicator applies at the commit: it gives the event its sequence number
// and its times then. TRUNCATE STREAM and PURGE TENANT are such operations
// too. So none of them shows in a read of the same transaction.
//
// A read of a Stream reads the keys of the visible events of its index by
// sequence number or of its index by emitted_at, which hold the position of
// each event in the Stream layer, and then the bytes of each event at its
// position. The read of the keys is the read of the transaction that decides
// its conflicts. The visible events of one tenant are one range of each
// index, and so are the visible events with no tenant. A scheduled event,
// which is not visible yet, has no key of these indexes, so no read of the
// Stream finds it. A read of the events of every tenant, which only a Query
// without a tenant ID makes, reads the whole Stream: the ranges of the
// tenants are apart, so no condition on seq or emitted_at narrows it, and it
// takes the keys of the index by sequence number alone.

// StreamColumn is a column of the events of a Stream as a statement reads
// them.
type StreamColumn struct {
	Name string
	Type types.Type
}

// The positions of the columns of an event in the values of its row.
const (
	EventIDColumn = iota
	SeqColumn
	EmittedAtColumn
	VisibleAtColumn
	TypeColumn
	TenantColumn
	OrderingKeyColumn
	NameColumn
	HeadersColumn
	PayloadColumn
)

// streamColumns holds the columns of the events, in their order.
var streamColumns = func() []StreamColumn {
	nullableString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		panic("access: a STRING cannot be Nullable: " + err.Error())
	}
	headers, err := types.MapOf(types.Of(types.String), types.Of(types.String))
	if err != nil {
		panic("access: a Map cannot have STRING keys and values: " + err.Error())
	}
	return []StreamColumn{
		{Name: "event_id", Type: types.Of(types.UUID)},
		{Name: "seq", Type: types.Of(types.Uint64)},
		{Name: "emitted_at", Type: types.Of(types.Timestamp)},
		{Name: "visible_at", Type: types.Of(types.Timestamp)},
		{Name: "type", Type: types.Of(types.String)},
		{Name: "tenant", Type: nullableString},
		{Name: "ordering_key", Type: nullableString},
		{Name: "name", Type: nullableString},
		{Name: "headers", Type: headers},
		{Name: "payload", Type: types.Of(types.Bytes)},
	}
}()

// StreamColumns returns the columns of the events of a Stream, in their
// order. The caller does not change them.
func StreamColumns() []StreamColumn { return streamColumns }

// Stream is a Stream as one statement reads or writes it.
type Stream struct {
	// Def is the definition of the Stream. It can be shared, so the package
	// does not change it.
	Def *catalog.Stream
	// Name is the name of the Stream with its namespace, for the errors.
	Name string
	// Tenant is the tenant ID of the transaction of the statement, or the
	// zero ID when the transaction has none. With a tenant ID, the
	// statement reads and writes the events of that tenant alone. Without
	// one, it reads and writes the events with no tenant, unless Every is
	// true.
	Tenant tenant.ID
	// Every is true when the statement reads the events of every tenant: a
	// Query without a tenant ID.
	Every bool
}

// EventTenant returns the tenant of an event that the transaction of the
// Stream s emits: the tenant ID of the transaction, or none when the
// transaction has no tenant ID.
func EventTenant(s Stream) (hasTenant bool, tenantID string) {
	if testport.Enabled && testport.Defect(defectStreamIgnoresTenant) {
		return false, ""
	}
	tenantID, hasTenant = s.Tenant.Get()
	return hasTenant, tenantID
}

// defectStreamIgnoresTenant is the defect of the test-only build that gives
// an event no tenant, whatever the tenant ID of the transaction, and that
// makes a read of one tenant read the events of every tenant of its shard.
const defectStreamIgnoresTenant = "stream_ignores_tenant"

// CreateStream writes the definition of the new Stream s and its name name
// in the namespace ns. full is the name of s with its namespace.
func CreateStream(tx Txn, ns catalog.ObjectID, name, full string, s *catalog.Stream) error {
	target, err := catalog.EncodeNameTarget(s.Object())
	if err != nil {
		return err
	}
	if err := putDefinition(tx, s, full); err != nil {
		return err
	}
	tx.Put(catalog.NameKey(ns, name), target)
	return nil
}

// AlterStream writes s, the new definition of the Stream full, which
// exists.
func AlterStream(tx Txn, full string, s *catalog.Stream) error {
	return putDefinition(tx, s, full)
}

// DropStream removes the name name of the Stream id in the namespace ns, and
// its definition. full is the name of the Stream with its namespace. It
// reads the definition of the Stream. A Stream with a Consumer fails with
// DEPENDENTS_EXIST, unless cascade is true: then it also removes the name
// and the definition of each Consumer of the Stream, in every namespace. The
// events of the Stream are on the shards of their tenants, and the removal
// of the definition removes them there: no key of the catalog holds an
// event.
func DropStream(tx Txn, ns catalog.ObjectID, name, full string, id catalog.ObjectID, cascade bool) error {
	st, err := streamDef(tx, id)
	if err != nil {
		return err
	}
	if len(st.Consumers) > 0 {
		if !cascade {
			return consumersExist(full, st.Consumers[0])
		}
		dropAttached(tx, st)
	}
	tx.Delete(catalog.NameKey(ns, name))
	tx.Delete(catalog.DescriptorKey(id))
	return nil
}

// WroteStream adds to the transaction the condition that the Stream s still
// exists at the commit. A statement calls it once, after it gave the
// transaction an operation on the events of s. A transaction that emitted
// events to a Stream, which another transaction dropped after its snapshot,
// fails with OBJECT_NOT_FOUND.
func WroteStream(tx Txn, s Stream) {
	tx.Require(streamExists{id: s.Def.ID, name: s.Name})
}

// streamExists is the condition that the Stream with the object ID id, whose
// name with its namespace is name, still exists at the commit.
type streamExists struct {
	id   catalog.ObjectID
	name string
}

// Check returns OBJECT_NOT_FOUND when state has no definition of the
// Stream.
func (c streamExists) Check(state txn.State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.id))
	if err != nil {
		return err
	}
	if !found {
		return catalog.NotFound("stream", c.name)
	}
	return nil
}

// The limits of an event.
const (
	// eventMaxBytes is the most bytes of the payload and of the names and
	// the values of the headers of one event.
	eventMaxBytes = 1 << 20
	// typeMaxBytes and typeMaxSegments bound the TYPE of an event.
	typeMaxBytes    = commitrequest.MaxEventTypeBytes
	typeMaxSegments = 16
	// headersMax is the most headers of an event, headerNameMaxBytes the
	// longest name of a header, and headersMaxBytes the most bytes of the
	// names and the values of the headers of an event.
	headersMax         = 64
	headerNameMaxBytes = 64
	headersMaxBytes    = 16 << 10
	// orderingKeyMaxBytes is the longest ordering key.
	orderingKeyMaxBytes = commitrequest.MaxOrderingKeyBytes
)

// Event is an event as an EMIT or a structured Emit gives it, before the
// checks of its parts. The tenant of the event is the tenant that the rules
// of the transaction gave it.
type Event struct {
	Type           string
	HasTenant      bool
	Tenant         string
	HasOrderingKey bool
	OrderingKey    string
	Headers        []logentry.StreamHeader
	Payload        []byte
}

// NewEvent checks the parts of the event e that a statement or a structured
// Emit gives to the Stream s, and returns the event with the ID id, as the
// Stream layer keeps it. The Adjudicator gives it its sequence number and
// its times at the commit. It fails with INVALID_VALUE when a part breaks
// its rule, and with SIZE_LIMIT_EXCEEDED when the payload and the headers
// are larger than an event takes. The headers of the result are in the
// order of the bytes of their names.
func NewEvent(s Stream, e Event, id [16]byte) (logentry.StreamEvent, error) {
	if err := checkEventType(e.Type); err != nil {
		return logentry.StreamEvent{}, err
	}
	if e.HasOrderingKey {
		if err := checkOrderingKey(e.OrderingKey); err != nil {
			return logentry.StreamEvent{}, err
		}
	}
	headers := slices.Clone(e.Headers)
	slices.SortFunc(headers, func(a, b logentry.StreamHeader) int { return strings.Compare(a.Name, b.Name) })
	headerBytes, err := checkHeaders(headers)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	if size := len(e.Payload) + headerBytes; size > eventMaxBytes {
		//msgcheck:allow the message holds the name of a stream and sizes, which the rule allows
		return logentry.StreamEvent{}, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("an event of the stream %s has %d bytes of payload and headers, more than the limit of %d bytes of an event", s.Name, size, eventMaxBytes),
			dberr.Field(reasons.MetadataLimit, "event"))
	}
	return logentry.StreamEvent{
		EventID:        id,
		Type:           e.Type,
		HasTenant:      e.HasTenant,
		Tenant:         e.Tenant,
		HasOrderingKey: e.HasOrderingKey,
		OrderingKey:    e.OrderingKey,
		Headers:        headers,
		Payload:        e.Payload,
	}, nil
}

// EventWriteSize returns the size of the event e that the writes of a
// transaction count: its ID, its sequence number and its two times, and the
// bytes of its parts.
func EventWriteSize(e logentry.StreamEvent) int {
	n := 16 + 3*8 + len(e.Type) + len(e.Tenant) + len(e.OrderingKey) + len(e.Name) + len(e.Payload)
	for _, h := range e.Headers {
		n += len(h.Name) + len(h.Value)
	}
	return n
}

// checkEventType checks the TYPE of an event: 1 to typeMaxBytes bytes, at
// most typeMaxSegments segments that '.' separates, each of the lower case
// letters, the digits, '_', and '-', and not empty. A TYPE that begins with
// '_' is the DB's.
func checkEventType(t string) error {
	switch {
	case t == "":
		return dberr.New(reasons.InvalidValue, "the TYPE of the event is empty; a TYPE has at least one character")
	case len(t) > typeMaxBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TYPE of the event has %d bytes, more than the limit of %d bytes", len(t), typeMaxBytes))
	case t[0] == '_':
		return dberr.New(reasons.InvalidValue, "the TYPE of the event begins with _, and the DB keeps such types for its own events")
	}
	segments := strings.Split(t, ".")
	if len(segments) > typeMaxSegments {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TYPE of the event has %d segments, more than the limit of %d segments", len(segments), typeMaxSegments))
	}
	for i, seg := range segments {
		if seg == "" {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the segment %d of the TYPE of the event is empty; write a name between two dots", i+1))
		}
		if at := strings.IndexFunc(seg, func(r rune) bool { return !nameChar(r) }); at >= 0 {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the segment %d of the TYPE of the event has a character that a TYPE does not take; a segment has the lower case letters, the digits, _, and -", i+1))
		}
	}
	return nil
}

// nameChar reports whether r is a character of a segment of a TYPE and of
// the name of a header: a lower case letter, a digit, '_', or '-'.
func nameChar(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-'
}

// checkOrderingKey checks an ordering key: 1 to orderingKeyMaxBytes bytes of
// UTF-8 with no control character.
func checkOrderingKey(k string) error {
	switch {
	case k == "":
		return dberr.New(reasons.InvalidValue, "the ORDERING KEY of the event is empty; write NULL for an event with no ordering key")
	case len(k) > orderingKeyMaxBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the ORDERING KEY of the event has %d bytes, more than the limit of %d bytes", len(k), orderingKeyMaxBytes))
	case !utf8.ValidString(k):
		return dberr.New(reasons.InvalidValue, "the ORDERING KEY of the event is not valid UTF-8")
	case strings.IndexFunc(k, unicode.IsControl) >= 0:
		return dberr.New(reasons.InvalidValue, "the ORDERING KEY of the event has a control character, which an ordering key does not take")
	}
	return nil
}

// checkHeaders checks the headers of an event, which are in the order of
// their names, and returns the bytes of their names and values. Two headers
// of one name fail with INVALID_REQUEST, and the other rules with
// INVALID_VALUE: at most headersMax headers, each name of 1 to
// headerNameMaxBytes bytes of the characters of a name that does not begin
// with '_', and at most headersMaxBytes bytes in all.
func checkHeaders(headers []logentry.StreamHeader) (int, error) {
	if len(headers) > headersMax {
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the event has %d headers, more than the limit of %d headers", len(headers), headersMax))
	}
	n := 0
	for i, h := range headers {
		switch {
		case i > 0 && h.Name == headers[i-1].Name:
			//msgcheck:allow the name of a header is a name that the statement writes, as the name of a column is
			return 0, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the event has two headers of the name %s; a header has one value", h.Name))
		case h.Name == "":
			return 0, dberr.New(reasons.InvalidValue, "the event has a header with an empty name")
		case len(h.Name) > headerNameMaxBytes:
			return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the event has a header whose name has %d bytes, more than the limit of %d bytes", len(h.Name), headerNameMaxBytes))
		case h.Name[0] == '_':
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose name begins with _, and the DB keeps such names for its own headers")
		case strings.IndexFunc(h.Name, func(r rune) bool { return !nameChar(r) }) >= 0:
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose name has a character that a name of a header does not take; a name has the lower case letters, the digits, _, and -")
		case !utf8.ValidString(h.Value):
			//msgcheck:allow the name of a header is a name that the statement writes, as the name of a column is
			return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the value of the header %s is not valid UTF-8", h.Name))
		}
		n += len(h.Name) + len(h.Value)
	}
	if n > headersMaxBytes {
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the headers of the event have %d bytes, more than the limit of %d bytes", n, headersMaxBytes))
	}
	return n, nil
}

// StreamReader is the transaction through which a statement reads the
// events of a Stream.
type StreamReader interface {
	ReverseTxn
	// StreamEvent returns the bytes of the event at the position pos of the
	// Stream layer, whose key in an index of its Stream is key: the shard
	// of the key holds the event. It reads the state that the transaction
	// reads.
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	// StreamEventAt returns the bytes of the event at the position pos of
	// the Stream streamID in the Stream layer of the shard of key: a key of
	// the state of a Consumer or of the events of a Stream, whose tenant
	// names the shard. It reads the state that the transaction reads.
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
}

// StreamRange is what a scan of the events of a Stream reads. A read of
// every tenant reads the whole Stream, and a read of one tenant reads a
// range of one of its indexes.
type StreamRange struct {
	// Every is true for a read of the events of every tenant. Tenant is the
	// tenant of the events of another read.
	Every  bool
	Tenant keyspace.Tenant
	// ByTime is true for a read of the index by emitted_at, and false for a
	// read of the index by sequence number.
	ByTime bool
	// SeqLower and SeqUpper bound the sequence numbers of a read by
	// sequence number, and TimeLower and TimeUpper the emitted_at, in
	// microseconds, of a read by emitted_at. The lower bound is in the range, and
	// the upper one is not. A bound whose Has field is false does not bound
	// the range.
	HasLower, HasUpper   bool
	SeqLower, SeqUpper   uint64
	TimeLower, TimeUpper int64
}

// span returns the keys that the range r of the Stream id reads. ok is
// false when r holds no key: its tenant is no tenant ID that a key holds,
// or its bounds leave nothing.
func (r StreamRange) span(id uint64) (lower, upper []byte, ok bool, err error) {
	if r.Every {
		s := keyspace.StreamEventGroupSpan(id)
		return s.Start, s.End, true, nil
	}
	var whole keyspace.Span
	if r.ByTime {
		whole, err = keyspace.StreamByEmittedAtSpan(id, r.Tenant)
	} else {
		whole, err = keyspace.StreamBySeqSpan(id, r.Tenant)
	}
	if err != nil {
		// A tenant ID with the byte that ends a tenant ID in a key has no
		// event.
		return nil, nil, false, nil
	}
	lower, upper = whole.Start, whole.End
	bound := func(v uint64, t int64) ([]byte, error) {
		if r.ByTime {
			return keyspace.StreamByEmittedAtKey(id, r.Tenant, t, 0)
		}
		return keyspace.StreamBySeqKey(id, r.Tenant, v)
	}
	if r.HasLower {
		if lower, err = bound(r.SeqLower, r.TimeLower); err != nil {
			return nil, nil, false, err
		}
	}
	if r.HasUpper {
		if upper, err = bound(r.SeqUpper, r.TimeUpper); err != nil {
			return nil, nil, false, err
		}
	}
	return lower, upper, bytes.Compare(lower, upper) < 0, nil
}

// ScanStream calls fn with the values of each event of the Stream s in the
// range r, in the order of the keys of the index that r reads, through the
// source src. The values are in the order of StreamColumns. It records the
// read of the range, and passes each event through acct. The events are
// those at the snapshot of the transaction: no write of the transaction is
// in them.
func ScanStream(tx StreamReader, src txn.Source, acct *account.Statement, s Stream, r StreamRange, fn func(values []types.Value) error) error {
	id := uint64(s.Def.ID)
	if testport.Enabled && testport.Defect(defectStreamIgnoresTenant) {
		r = StreamRange{Every: true}
	}
	lower, upper, ok, err := r.span(id)
	if err != nil || !ok {
		return err
	}
	// tenantSpan and seqSpan are the keys of the tenant of the last key of a
	// read of every tenant, and of its index by sequence number.
	var tenantSpan, seqSpan keyspace.Span
	return tx.Scan(src, lower, upper, func(key, value []byte) error {
		if r.Every {
			// The whole Stream holds the keys of every index and the counts
			// of each tenant. Only the keys of the visible events by
			// sequence number are events that the read returns.
			if !inSpan(key, tenantSpan) {
				_, kt, _, err := keyspace.DecodeStreamEventPrefix(key)
				if err != nil {
					return err
				}
				if tenantSpan, err = keyspace.StreamEventSpan(id, kt.Scope()); err != nil {
					return err
				}
				if seqSpan, err = keyspace.StreamBySeqSpan(id, kt); err != nil {
					return err
				}
			}
			if !inSpan(key, seqSpan) {
				return acct.Pass(len(key) + len(value))
			}
		}
		var pos uint64
		if r.ByTime {
			v, err := keyspace.DecodeStreamByEmittedAtValue(value)
			if err != nil {
				return err
			}
			pos = v.Pos
		} else {
			v, err := keyspace.DecodeStreamBySeqValue(value)
			if err != nil {
				return err
			}
			pos = v.Pos
		}
		data, err := tx.StreamEvent(key, pos)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(key) + len(value) + len(data)); err != nil {
			return err
		}
		e, err := logentry.DecodeStreamEvent(data)
		if err != nil {
			return err
		}
		values, err := EventValues(e)
		if err != nil {
			return err
		}
		return fn(values)
	})
}

// inSpan reports whether key is in the span s, which is the zero Span for
// no key.
func inSpan(key []byte, s keyspace.Span) bool {
	return s.Start != nil && bytes.Compare(key, s.Start) >= 0 && bytes.Compare(key, s.End) < 0
}

// EventValues returns the values of the event e, in the order of
// StreamColumns.
func EventValues(e logentry.StreamEvent) ([]types.Value, error) {
	headers, err := headersValue(e.Headers)
	if err != nil {
		return nil, err
	}
	emitted, ok := timeval.TimestampFromMicros(e.EmittedAt)
	if !ok {
		return nil, fmt.Errorf("the event %d has the emitted_at %d, outside the range of TIMESTAMP", e.Seq, e.EmittedAt)
	}
	visible, ok := timeval.TimestampFromMicros(e.VisibleAt)
	if !ok {
		return nil, fmt.Errorf("the event %d has the visible_at %d, outside the range of TIMESTAMP", e.Seq, e.VisibleAt)
	}
	values := make([]types.Value, len(streamColumns))
	values[EventIDColumn] = types.UUIDValue(uuid.UUID(e.EventID))
	values[SeqColumn] = types.Uint64Value(e.Seq)
	values[EmittedAtColumn] = types.TimestampValue(emitted)
	values[VisibleAtColumn] = types.TimestampValue(visible)
	values[TypeColumn] = types.StringValue(e.Type)
	values[TenantColumn] = optionalString(e.HasTenant, e.Tenant)
	values[OrderingKeyColumn] = optionalString(e.HasOrderingKey, e.OrderingKey)
	values[NameColumn] = optionalString(e.HasName, e.Name)
	values[HeadersColumn] = headers
	values[PayloadColumn] = types.BytesValue(string(e.Payload))
	return values, nil
}

// optionalString returns s as a STRING, or NULL when has is false.
func optionalString(has bool, s string) types.Value {
	if !has {
		return types.Null()
	}
	return types.StringValue(s)
}

// headersValue returns the headers as a Map(STRING, STRING) value.
func headersValue(headers []logentry.StreamHeader) (types.Value, error) {
	keys := make([]types.Value, len(headers))
	values := make([]types.Value, len(headers))
	for i, h := range headers {
		keys[i], values[i] = types.StringValue(h.Name), types.StringValue(h.Value)
	}
	v, err := types.MapValue(keys, values)
	if err != nil {
		return types.Value{}, fmt.Errorf("the headers of an event as a Map: %w", err)
	}
	return v, nil
}

// Look reads the keys from lower up to upper, as a statement reads a
// system view: it records no read.
type Look func(lower, upper []byte, fn func(key, value []byte) error) error

// StreamTotals is what the shards hold of the events of a Stream.
type StreamTotals struct {
	// EventCount and SizeBytes are the sums of the shards, of the visible
	// and the scheduled events, and MaxShardBytes the most bytes of one
	// shard. ScheduledCount is the sum of the scheduled events alone.
	EventCount, SizeBytes, MaxShardBytes uint64
	ScheduledCount                       uint64
	// OldestVisibleAt is the visible_at of the oldest visible event, in
	// microseconds, when HasOldest is true.
	HasOldest       bool
	OldestVisibleAt int64
	// NextScheduledAt is the visible_at of the next scheduled event, in
	// microseconds, when HasNextScheduled is true.
	HasNextScheduled bool
	NextScheduledAt  int64
	// UnmatchedCount is the number of the visible events of a 'WORKQUEUE'
	// Stream that no Consumer took, and OldestUnmatchedAt the visible_at of
	// the oldest of them, in microseconds, when HasOldestUnmatched is true.
	UnmatchedCount     uint64
	HasOldestUnmatched bool
	OldestUnmatchedAt  int64
}

// ReadStreamTotals reads with look what the shards that look reads hold of
// the events of the Stream id: the counts of each shard, the oldest visible
// event of each tenant, the next scheduled event of each tenant, and the
// oldest event of each tenant that no Consumer took. Each
// shard has its own key of its counts, so look passes one for each shard
// that has events of the Stream. It passes each key through acct.
func ReadStreamTotals(look Look, acct *account.Statement, id catalog.ObjectID) (StreamTotals, error) {
	var t StreamTotals
	key := keyspace.StreamShardStatsKey(uint64(id))
	err := look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		s, err := keyspace.DecodeStreamShardStats(v)
		if err != nil {
			return err
		}
		count, size := s.Events()
		t.EventCount += count
		t.SizeBytes += size
		t.ScheduledCount += s.ScheduledCount
		t.UnmatchedCount += s.UnmatchedCount
		t.MaxShardBytes = max(t.MaxShardBytes, size)
		return nil
	})
	if err != nil {
		return StreamTotals{}, err
	}
	ages := keyspace.StreamShardAgeSpan(uint64(id))
	err = look(ages.Start, ages.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, visibleAt, _, err := keyspace.DecodeStreamShardAgeKey(k)
		if err != nil {
			return err
		}
		if !t.HasOldest || visibleAt < t.OldestVisibleAt {
			t.HasOldest, t.OldestVisibleAt = true, visibleAt
		}
		return nil
	})
	if err != nil {
		return StreamTotals{}, err
	}
	scheds := keyspace.StreamShardSchedSpan(uint64(id))
	err = look(scheds.Start, scheds.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, at, _, err := keyspace.DecodeStreamShardSchedKey(k)
		if err != nil {
			return err
		}
		if !t.HasNextScheduled || at < t.NextScheduledAt {
			t.HasNextScheduled, t.NextScheduledAt = true, at
		}
		return nil
	})
	if err != nil {
		return StreamTotals{}, err
	}
	unmatched := keyspace.StreamShardUnmatchedSpan(uint64(id))
	err = look(unmatched.Start, unmatched.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, at, _, err := keyspace.DecodeStreamShardUnmatchedKey(k)
		if err != nil {
			return err
		}
		if !t.HasOldestUnmatched || at < t.OldestUnmatchedAt {
			t.HasOldestUnmatched, t.OldestUnmatchedAt = true, at
		}
		return nil
	})
	if err != nil {
		return StreamTotals{}, err
	}
	return t, nil
}

// TenantStreamStats is what a shard holds of the events of one tenant of a
// Stream, or of its events with no tenant.
type TenantStreamStats struct {
	// HasTenant is false for the events with no tenant, and Tenant is the
	// tenant ID of the others.
	HasTenant bool
	Tenant    string
	// EventCount is the number of the events, visible and scheduled, and
	// SizeBytes the sum of their sizes. ScheduledCount is the number of the
	// scheduled events alone.
	EventCount, SizeBytes uint64
	ScheduledCount        uint64
	// OldestVisibleAt is the visible_at of the oldest visible event, in
	// microseconds, when the tenant has a visible event.
	OldestVisibleAt int64
	// NextScheduledAt is the visible_at of the next scheduled event, in
	// microseconds, when ScheduledCount is more than 0.
	NextScheduledAt int64
	// UnmatchedCount is the number of the visible events of a 'WORKQUEUE'
	// Stream that no Consumer took, and OldestUnmatchedAt the visible_at of
	// the oldest of them, in microseconds, when UnmatchedCount is more than
	// 0.
	UnmatchedCount    uint64
	OldestUnmatchedAt int64
}

// ReadTenantStreamStats calls fn with what look reads of each tenant of the
// Stream id that has events: of the tenant tn alone, or of every tenant and
// of the events with no tenant for the zero ID. The keys of the lowest
// positions of the live events of the tenants on each shard name the
// tenants that have events, visible or scheduled, one key for each, so the
// read grows with the tenants and not with the events. The keys of the
// lowest positions that a Consumer holds name no tenant with live events,
// so the read skips them. It passes each key through acct.
func ReadTenantStreamStats(look Look, acct *account.Statement, id catalog.ObjectID, tn tenant.ID, fn func(TenantStreamStats) error) error {
	if s, ok := tn.Get(); ok {
		return tenantStats(look, acct, id, keyspace.ForTenant(s), fn)
	}
	owners := keyspace.StreamShardMinPosSpan(uint64(id))
	return look(owners.Start, owners.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, _, owner, err := keyspace.DecodeStreamShardMinPosKey(k)
		if err != nil {
			return err
		}
		if _, held := owner.Consumer(); held {
			return nil
		}
		kt, err := keyspace.DecodeStreamTenantPart(v)
		if err != nil {
			return err
		}
		return tenantStats(look, acct, id, kt, fn)
	})
}

// tenantStats calls fn with what look reads of the events of the tenant kt
// of the Stream id, when it has events.
func tenantStats(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant, fn func(TenantStreamStats) error) error {
	key, err := keyspace.StreamTenantStatsKey(uint64(id), kt)
	if err != nil {
		// A tenant ID that a key cannot hold has no events.
		return nil
	}
	var stats *keyspace.StreamTenantStats
	err = look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		s, err := keyspace.DecodeStreamTenantStats(v)
		if err != nil {
			return err
		}
		stats = &s
		return nil
	})
	if err != nil || stats == nil {
		return err
	}
	tid, has := kt.ID()
	count, size := stats.Events()
	out := TenantStreamStats{
		HasTenant: has, Tenant: tid, EventCount: count, SizeBytes: size, ScheduledCount: stats.ScheduledCount,
		OldestVisibleAt: stats.OldestVisibleAt, NextScheduledAt: stats.NextScheduledAt, UnmatchedCount: stats.UnmatchedCount,
	}
	if stats.UnmatchedCount > 0 {
		span, err := keyspace.StreamUnmatchedSpan(uint64(id), kt)
		if err != nil {
			return err
		}
		err = look(span.Start, span.End, func(k, v []byte) error {
			if err := acct.Pass(len(k) + len(v)); err != nil {
				return err
			}
			_, _, at, _, err := keyspace.DecodeStreamUnmatchedKey(k)
			if err != nil {
				return err
			}
			out.OldestUnmatchedAt = at
			return errPageStop
		})
		if err != nil && !errors.Is(err, errPageStop) {
			return err
		}
	}
	return fn(out)
}
