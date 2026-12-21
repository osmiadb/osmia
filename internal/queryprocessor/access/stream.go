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
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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
// Stream finds it. A read of the events of every tenant, which only a CROSS
// TENANT query makes, reads the keys of the Stream of every tenant, before
// the keys of the events with no tenant: the ranges of the tenants are
// apart, so no condition on seq or emitted_at narrows it, and it takes the
// keys of the index by sequence number alone.

// EventTenant returns the tenant of an event that the transaction of the
// Stream s emits: the tenant ID of the transaction, or none when the
// transaction has no tenant ID.
func EventTenant(s catalog.StreamRef) (hasTenant bool, typeID uint64, tenantID string) {
	if defectOn(defectStreamIgnoresTenant) {
		return false, 0, ""
	}
	tenantID, hasTenant = s.Tenant.Get()
	return hasTenant, s.Tenant.TypeID(), tenantID
}

// WroteStream adds to the transaction the condition that the Stream or the
// Queue s still exists at the commit. A statement calls it once, after it
// gave the transaction an operation on the events of s. A transaction that
// emitted events to an object, which another transaction dropped after its
// snapshot, fails with OBJECT_NOT_FOUND.
func WroteStream(tx TableWriter, s catalog.StreamRef) {
	tx.Require(eventsExist{id: s.ID, kind: s.Kind, name: s.NameIdent})
}

// WroteQueue adds to the transaction the condition that the Queue id, whose
// name with its namespace is name, still exists at the commit, as
// WroteStream does for a Stream.
func WroteQueue(tx TableWriter, id catalog.ObjectID, name dberr.Ident) {
	tx.Require(eventsExist{id: id, kind: catalog.KindQueue, name: name})
}

// WroteDeadLetters adds to the transaction the condition that the Consumer
// or the Queue o still exists at the commit, as WroteStream does for a
// Stream. A statement calls it once, after it gave the transaction an event
// for the DLQ of o. The condition is on the events of the Stream or the
// Queue of o, so it also requires the columns of the events that the
// transaction wrote by their names.
func WroteDeadLetters(tx TableWriter, o txn.DeadLetterOwner) {
	tx.Require(dlqOwnerExists{o: o})
}

// dlqOwnerExists is the condition that the Consumer or the Queue o still
// exists at the commit.
type dlqOwnerExists struct {
	o txn.DeadLetterOwner
}

var _ txn.WriteCondition = dlqOwnerExists{}

// Object returns the object ID of the Stream or the Queue of the events of
// the DLQ.
func (c dlqOwnerExists) Object() catalog.ObjectID { return c.o.Stream }

// Check returns OBJECT_NOT_FOUND, which names the Consumer or the Queue,
// when state has no definition of it.
func (c dlqOwnerExists) Check(state txn.State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.o.ID))
	if err != nil {
		return err
	}
	if !found {
		return catalog.NotFoundKind(c.o.Kind, c.o.NameIdent)
	}
	return nil
}

// eventsExist is the condition that the Stream or the Queue with the object
// ID id, of the kind kind, whose name with its namespace is name, still
// exists at the commit.
type eventsExist struct {
	id   catalog.ObjectID
	kind catalog.ObjectKind
	name dberr.Ident
}

var _ txn.WriteCondition = eventsExist{}

// Object returns the object ID of the Stream or the Queue.
func (c eventsExist) Object() catalog.ObjectID { return c.id }

// Check returns OBJECT_NOT_FOUND when state has no definition of the
// object.
func (c eventsExist) Check(state txn.State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.id))
	if err != nil {
		return err
	}
	if !found {
		return catalog.NotFoundKind(c.kind, c.name)
	}
	return nil
}

// The limits of an event.
const (
	// eventMaxBytes is the most bytes of the typed columns and of the names
	// and the values of the headers of one event.
	eventMaxBytes = 1 << 20
	// headersMax is the most headers of an event, headerNameMaxBytes the
	// longest name of a header, and headersMaxBytes the most bytes of the
	// names and the values of the headers of an event.
	headersMax         = 64
	headerNameMaxBytes = 64
	headersMaxBytes    = 16 << 10
	// orderingKeyMaxBytes is the longest ordering key.
	orderingKeyMaxBytes = commitrequest.MaxOrderingKeyBytes
)

// Event is an event as an EMIT gives it, before the checks of its parts:
// the values of the columns of the EventSchema of its object, in their
// order, and its ordering key and its headers.
type Event struct {
	Values         []types.Value
	HasOrderingKey bool
	OrderingKey    string
	Headers        []logentry.StreamHeader
}

// NewEvent checks the parts of the event e that a statement gives to the
// Stream or the Queue s, and returns the event with the ID id, as the Stream
// layer keeps it: its columns in the encoding of EncodeEventColumns, and
// the tenant of the transaction for an object with TENANT KEY. The
// Adjudicator gives it its sequence number and its times at the commit.
//
// It fails with NOT_NULL_VIOLATION when a column that does not allow NULL
// has NULL, with TENANT_MISMATCH when the column of TENANT KEY has another
// tenant than the transaction, with INVALID_VALUE when a value or a part
// breaks its rule, and with SIZE_LIMIT_EXCEEDED when the columns and the
// headers are larger than an event takes. The headers of the result are in
// the order of the bytes of their names.
func NewEvent(s catalog.StreamRef, e Event, id [16]byte) (logentry.StreamEvent, error) {
	return newEvent(s, e, id, func(out *logentry.StreamEvent) error {
		if err := checkEventTenant(s, e.Values); err != nil {
			return err
		}
		var typeID uint64
		out.HasTenant, typeID, out.Tenant = EventTenant(s)
		out.TenantTypeID = ids.TenantTypeID(typeID)
		return nil
	})
}

// NewOutboxEvent checks the parts of the event e that an EMIT ASYNC INTO
// gives to the Stream or the Queue s, as NewEvent does, and returns the
// event with the ID id, and its receiver: the tenant that the column of
// TENANT KEY names, or no tenant for an object without TENANT KEY. The event
// has the tenant of its receiver. A column of TENANT KEY whose value is no
// tenant ID of the tenant type of s fails with INVALID_VALUE: the value
// names any tenant, and not the tenant of the transaction.
func NewOutboxEvent(s catalog.StreamRef, e Event, id [16]byte) (logentry.StreamEvent, keyspace.Tenant, error) {
	dst := keyspace.NoTenant()
	ev, err := newEvent(s, e, id, func(out *logentry.StreamEvent) error {
		pos, found := s.Events.ColumnIndex(s.Events.TenantColumn)
		if !found {
			return fmt.Errorf("the %s %d has the tenant column ID %d, which is no column of its events", strings.ToLower(s.ObjectType()), s.ID, s.Events.TenantColumn)
		}
		c := s.Events.Columns[pos]
		tn, err := tenant.OfMsg(uint64(s.Events.TenantType), e.Values[pos], dberr.Sprintf("the tenant column %s of an event of the %s %s", dberr.IdentOf(c), dberr.IdentOf(s.Kind), s.NameIdent))
		if err != nil {
			return err
		}
		tid, _ := tn.Get()
		out.HasTenant, out.TenantTypeID, out.Tenant = true, ids.TenantTypeID(tn.TypeID()), tid
		dst = keyspace.ForTenant(ids.TenantTypeID(tn.TypeID()), tid)
		return nil
	})
	return ev, dst, err
}

// newEvent is NewEvent with the check and the tenant of an event of an
// object with TENANT KEY that tenantOf gives.
func newEvent(s catalog.StreamRef, e Event, id [16]byte, tenantOf func(out *logentry.StreamEvent) error) (logentry.StreamEvent, error) {
	cols := s.Events.Columns
	if err := checkEventColumns(s, e.Values); err != nil {
		return logentry.StreamEvent{}, err
	}
	out := logentry.StreamEvent{EventID: id}
	if s.Events.HasTenant() {
		if err := tenantOf(&out); err != nil {
			return logentry.StreamEvent{}, err
		}
	}
	if e.HasOrderingKey {
		if err := checkOrderingKey(e.OrderingKey); err != nil {
			return logentry.StreamEvent{}, err
		}
		out.HasOrderingKey, out.OrderingKey = true, logentry.NewEventText(e.OrderingKey)
	}
	headers := slices.Clone(e.Headers)
	slices.SortFunc(headers, func(a, b logentry.StreamHeader) int { return strings.Compare(a.Name, b.Name) })
	headerBytes, err := checkHeaders(headers)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	payload, err := EncodeEventColumns(cols, e.Values)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	if err := checkEventSize(s, len(payload)+headerBytes); err != nil {
		return logentry.StreamEvent{}, err
	}
	out.Headers, out.Payload = headers, logentry.NewEventBytes(payload)
	return out, nil
}

// checkEventColumns checks values, the values of the columns of an event of
// s in the order of s.Events.Columns, against their columns. It fails with
// NOT_NULL_VIOLATION when a column that does not allow NULL has NULL, and
// with INVALID_VALUE or VALUE_OUT_OF_RANGE when a value breaks the rule of
// its type.
func checkEventColumns(s catalog.StreamRef, values []types.Value) error {
	cols := s.Events.Columns
	if len(values) != len(cols) {
		return fmt.Errorf("an event of the %s %s has %d values, and its definition has %d columns", strings.ToLower(s.ObjectType()), s.Name, len(values), len(cols))
	}
	for j, c := range cols {
		v := values[j]
		if v.IsNull() {
			if !allowsNull(c) {
				fields := []dberr.FieldValue{
					dberr.FieldIdent(reasons.MetadataObjectName, s.NameIdent),
					dberr.FieldIdent(reasons.MetadataColumn, dberr.IdentOf(c)),
				}
				if fv, ok := catalog.ObjectTypeField(s.ObjectType()); ok {
					fields = append(fields, fv)
				}
				return dberr.NewMsg(reasons.NotNullViolation, dberr.Sprintf("the column %s of the %s %s does not allow NULL", dberr.IdentOf(c), dberr.IdentOf(s.Kind), s.NameIdent), fields...)
			}
			continue
		}
		if err := c.Type.Check(v); err != nil {
			var de *dberr.Error
			if !errors.As(err, &de) {
				return fmt.Errorf("an event of the %s %d: the column %q: %w", strings.ToLower(s.ObjectType()), s.ID, c.Name, err)
			}
			return de.WithinMsg(dberr.Sprintf("the value of the column %s of the %s %s", dberr.IdentOf(c), dberr.IdentOf(s.Kind), s.NameIdent))
		}
	}
	return nil
}

// checkEventSize fails with SIZE_LIMIT_EXCEEDED when size, the bytes of the
// typed columns and of the headers of an event of s, is over the limit of
// an event.
func checkEventSize(s catalog.StreamRef, size int) error {
	if size > eventMaxBytes {
		return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("an event of the %s %s has %d bytes of columns and headers, more than the limit of %d bytes of an event", dberr.IdentOf(s.Kind), s.NameIdent, size, eventMaxBytes),
			dberr.Field(reasons.MetadataLimit, "event"))
	}
	return nil
}

// checkEventTenant fails with TENANT_MISMATCH when the column of TENANT KEY
// of the values of an event of s has another tenant than the transaction,
// and with INVALID_VALUE when its value breaks the rule of tenant IDs. The
// value is not NULL: the column does not allow NULL.
func checkEventTenant(s catalog.StreamRef, values []types.Value) error {
	pos, found := s.Events.ColumnIndex(s.Events.TenantColumn)
	if !found {
		return fmt.Errorf("the %s %d has the tenant column ID %d, which is no column of its events", strings.ToLower(s.ObjectType()), s.ID, s.Events.TenantColumn)
	}
	c := s.Events.Columns[pos]
	got, err := tenant.OfMsg(uint64(s.Events.TenantType), values[pos], dberr.Sprintf("the tenant column %s of an event of the %s %s", dberr.IdentOf(c), dberr.IdentOf(s.Kind), s.NameIdent))
	if err != nil {
		return err
	}
	if got != s.Tenant {
		return dberr.NewMsg(reasons.TenantMismatch, dberr.Sprintf("the tenant column %s of an event of the %s %s has another tenant ID than the transaction; a transaction with a tenant ID emits only the events of its tenant", dberr.IdentOf(c), dberr.IdentOf(s.Kind), s.NameIdent))
	}
	return nil
}

// EventWriteSize returns the size of the event e that the writes of a
// transaction count: its ID, its sequence number and its two times, and the
// bytes of its parts.
func EventWriteSize(e logentry.StreamEvent) int {
	n := 16 + 3*8 + len(e.Tenant) + e.OrderingKey.Len() + e.Name.Len() + e.Payload.Len()
	for _, h := range e.Headers {
		n += len(h.Name) + h.Value.Len()
	}
	return n
}

// nameChar reports whether r is a character of the name of a header: a
// lower case letter, a digit, '_', or '-'.
func nameChar(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-'
}

// headerName is a validated event header name (1..headerNameMaxBytes bytes of
// [a-z0-9_-]) that an error message may hold.
type headerName struct {
	s string
}

func (h headerName) IdentName() string { return h.s }

func parseHeaderName(s string) (headerName, bool) {
	if s == "" || len(s) > headerNameMaxBytes {
		return headerName{}, false
	}
	if strings.IndexFunc(s, func(r rune) bool { return !nameChar(r) }) >= 0 {
		return headerName{}, false
	}
	return headerName{s: s}, true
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
// headerNameMaxBytes bytes of the characters of a name, and at most
// headersMaxBytes bytes in all. The headers belong to the user: the DB
// keeps no name of a header for itself.
func checkHeaders(headers []logentry.StreamHeader) (int, error) {
	if len(headers) > headersMax {
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the event has %d headers, more than the limit of %d headers", len(headers), headersMax))
	}
	n := 0
	for i, h := range headers {
		hn, valid := parseHeaderName(h.Name)
		switch {
		case i > 0 && h.Name == headers[i-1].Name:
			return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the event has two headers of the name %s; a header has one value", dberr.IdentOf(hn)))
		case h.Name == "":
			return 0, dberr.New(reasons.InvalidValue, "the event has a header with an empty name")
		case len(h.Name) > headerNameMaxBytes:
			return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the event has a header whose name has %d bytes, more than the limit of %d bytes", len(h.Name), headerNameMaxBytes))
		case !valid:
			return 0, dberr.New(reasons.InvalidValue, "the event has a header whose name has a character that a name of a header does not take; a name has the lower case letters, the digits, _, and -")
		case !utf8.ValidString(h.Value.Raw()):
			return 0, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the value of the header %s is not valid UTF-8", dberr.IdentOf(hn)))
		}
		n += len(h.Name) + h.Value.Len()
	}
	if n > headersMaxBytes {
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the headers of the event have %d bytes, more than the limit of %d bytes", n, headersMaxBytes))
	}
	return n, nil
}

// EventReader is the transaction through which a statement reads the
// events of a Stream.
type EventReader interface {
	Reader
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

// StreamRange is what a scan of the events of a Stream or a Queue reads. A
// read of every tenant reads the keys of the object of each tenant, and a
// read of one tenant, or of the events with no tenant, reads a range of one
// of its indexes.
type StreamRange struct {
	// Every is true for a read of the events of every tenant, without the
	// events with no tenant. Tenant is the tenant of the events of another
	// read.
	Every  bool
	Tenant keyspace.Tenant
	// Index is the index that the read takes. A read of the visible events
	// takes the index by sequence number or by emitted_at.
	Index catalog.EventIndex
	// SeqLower and SeqUpper bound the sequence numbers of a read by
	// sequence number, and TimeLower and TimeUpper the emitted_at or the
	// visible_at, in microseconds, of a read by time. The lower bound is in
	// the range, and the upper one is not. A bound whose Has field is false
	// does not bound the range.
	HasLower, HasUpper   bool
	SeqLower, SeqUpper   uint64
	TimeLower, TimeUpper int64
	// Name is the name of the event of a read by name, and EventID the ID
	// of the event of a read by event ID.
	Name    string
	EventID [16]byte
	// Fenced holds the tenants that a read of every tenant leaves out.
	Fenced FencedSet
}

// bounded returns the range of the index whole of the range r, whose keys
// key gives for a sequence number or a time: from the key of the lower
// bound up to the key of the upper bound. ok is false when the bounds leave
// nothing.
func (r StreamRange) bounded(whole keyspace.Span, key func(seq uint64, at int64) ([]byte, error)) (lower, upper []byte, ok bool, err error) {
	lower, upper = whole.Start, whole.End
	if r.HasLower {
		if lower, err = key(r.SeqLower, r.TimeLower); err != nil {
			return nil, nil, false, err
		}
	}
	if r.HasUpper {
		if upper, err = key(r.SeqUpper, r.TimeUpper); err != nil {
			return nil, nil, false, err
		}
	}
	return lower, upper, bytes.Compare(lower, upper) < 0, nil
}

// span returns the keys that the range r of the visible events of the
// Stream id reads. ok is false when r holds no key: its tenant is no tenant
// ID that a key holds, or its bounds leave nothing.
func (r StreamRange) span(id ids.ObjectID) (lower, upper []byte, ok bool, err error) {
	if r.Every {
		// The keys of the events with no tenant are after the keys of
		// every tenant.
		none, err := streamkey.StreamEventSpan(id, keyspace.NoTenant().Scope())
		if err != nil {
			return nil, nil, false, err
		}
		return streamkey.StreamEventGroupSpan(id).Start, none.Start, true, nil
	}
	if r.Index == catalog.IndexEmittedAt {
		whole, err := streamkey.StreamByEmittedAtSpan(id, r.Tenant)
		if err != nil {
			// A tenant ID with the byte that ends a tenant ID in a key has
			// no event.
			return nil, nil, false, nil
		}
		return r.bounded(whole, func(_ uint64, at int64) ([]byte, error) {
			return streamkey.StreamByEmittedAtKey(id, r.Tenant, ids.EpochMicros(at), 0)
		})
	}
	whole, err := streamkey.StreamBySeqSpan(id, r.Tenant)
	if err != nil {
		return nil, nil, false, nil
	}
	return r.bounded(whole, func(seq uint64, _ int64) ([]byte, error) {
		return streamkey.StreamBySeqKey(id, r.Tenant, ids.StreamSeq(seq))
	})
}

// ScanStream calls fn with the values of each event of the Stream s in the
// range r, in the order of the keys of the index that r reads, through the
// source src. The values are in the order of StreamColumns. It records the
// read of the range, and passes each event through acct. The events are
// those at the snapshot of the transaction: no write of the transaction is
// in them. A read of every tenant reads the ranges of the keys between the
// tenants of r.Fenced, and none of their keys.
func ScanStream(tx EventReader, src catalog.ReadSource, acct *account.Statement, s catalog.StreamRef, r StreamRange, fn func(values []types.Value) error) error {
	id := s.ID
	if defectOn(defectStreamIgnoresTenant) {
		r = StreamRange{Every: true}
	}
	lower, upper, ok, err := r.span(id)
	if err != nil || !ok {
		return err
	}
	// tenantSpan and seqSpan are the keys of the tenant of the last key of a
	// read of every tenant, and of its index by sequence number.
	var tenantSpan, seqSpan keyspace.Span
	visit := func(key, value []byte) error {
		if r.Every {
			// The whole Stream holds the keys of every index and the counts
			// of each tenant. Only the keys of the visible events by
			// sequence number are events that the read returns.
			if !inSpan(key, tenantSpan) {
				_, kt, _, err := streamkey.DecodeStreamEventPrefix(key)
				if err != nil {
					return err
				}
				if tenantSpan, err = streamkey.StreamEventSpan(id, kt.Scope()); err != nil {
					return err
				}
				if seqSpan, err = streamkey.StreamBySeqSpan(id, kt); err != nil {
					return err
				}
			}
			if !inSpan(key, seqSpan) {
				return acct.Pass(len(key) + len(value))
			}
		}
		var pos uint64
		if r.Index == catalog.IndexEmittedAt {
			v, err := streamkey.DecodeStreamByEmittedAtValue(value)
			if err != nil {
				return err
			}
			pos = uint64(v.Pos)
		} else {
			v, err := streamkey.DecodeStreamBySeqValue(value)
			if err != nil {
				return err
			}
			pos = uint64(v.Pos)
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
		values, err := EventValues(e, s.Events.Columns)
		if err != nil {
			return err
		}
		return fn(values)
	}
	if !r.Every || r.Fenced.Len() == 0 {
		return tx.Scan(src, lower, upper, visit)
	}
	return r.Fenced.outside(lower, upper, func(kt keyspace.Tenant) (keyspace.Span, error) {
		return streamkey.StreamEventSpan(id, kt.Scope())
	}, func(lower, upper []byte) error {
		return tx.Scan(src, lower, upper, visit)
	})
}

// inSpan reports whether key is in the span s, which is the zero Span for
// no key.
func inSpan(key []byte, s keyspace.Span) bool {
	return s.Start != nil && bytes.Compare(key, s.Start) >= 0 && bytes.Compare(key, s.End) < 0
}

// EventValues returns the values of the event e as a read of events gives
// them: the values of the system columns of EventSystemColumns, then extra,
// the values of the system columns of the read after them, and then the
// value of each column of cols, the columns of the EventSchema of the
// object at the catalog version of the read. A column that the event has no
// field of has the value that ADD COLUMN gave to the events before it.
func EventValues(e logentry.StreamEvent, cols []catalog.Column, extra ...types.Value) ([]types.Value, error) {
	headers, err := headersValue(e.Headers)
	if err != nil {
		return nil, err
	}
	emitted, ok := timeval.TimestampFromMicros(int64(e.EmittedAt))
	if !ok {
		return nil, fmt.Errorf("the event %d has the emitted_at %d, outside the range of TIMESTAMP", e.Seq, e.EmittedAt)
	}
	visible, ok := timeval.TimestampFromMicros(int64(e.VisibleAt))
	if !ok {
		return nil, fmt.Errorf("the event %d has the visible_at %d, outside the range of TIMESTAMP", e.Seq, e.VisibleAt)
	}
	causedBy := causedByValue(e.CausedBy)
	base := catalog.EventSystemColumnCount + len(extra)
	values := make([]types.Value, base+len(cols))
	values[catalog.EventIDColumn] = types.UUIDValue(uuid.UUID(e.EventID))
	values[catalog.SeqColumn] = types.Uint64Value(uint64(e.Seq))
	values[catalog.EmittedAtColumn] = types.TimestampValue(emitted)
	values[catalog.VisibleAtColumn] = types.TimestampValue(visible)
	values[catalog.OrderingKeyColumn] = optionalString(e.HasOrderingKey, e.OrderingKey.Raw())
	values[catalog.NameColumn] = optionalString(e.HasName, e.Name.Raw())
	values[catalog.HeadersColumn] = headers
	values[catalog.CausedByColumn] = causedBy
	copy(values[catalog.EventSystemColumnCount:], extra)
	if err := DecodeEventColumnsInto(cols, nil, e.Payload.Bytes(), values[base:]); err != nil {
		return nil, fmt.Errorf("the event %d: %w", e.Seq, err)
	}
	return values, nil
}

// TickValues returns the values of _scheduled_at and _trigger of the tick
// e of a Schedule, in this order, for the system columns of a read of the
// unsettled events or of the DLQ of a Schedule. An event of a Schedule that
// is no tick is a defect of the state.
func TickValues(e logentry.StreamEvent) ([]types.Value, error) {
	if !e.HasTick {
		return nil, fmt.Errorf("the event %d of a schedule is no tick", e.Seq)
	}
	at, ok := timeval.TimestampFromMicros(e.ScheduledAt)
	if !ok {
		return nil, fmt.Errorf("the tick %d has a scheduled time outside the range of TIMESTAMP", e.Seq)
	}
	trigger := "cron"
	if e.Trigger == logentry.TickManual {
		trigger = "manual"
	}
	return []types.Value{types.TimestampValue(at), types.StringValue(trigger)}, nil
}

// ownerEventValues returns the values of the event e of a read of the
// unsettled events or of the DLQ of an object, as EventValues does with the
// values state of the columns of the read after EventSystemColumns: after
// the values of TickValues for a Schedule, whose events are ticks.
func ownerEventValues(e logentry.StreamEvent, ticks bool, cols []catalog.Column, state ...types.Value) ([]types.Value, error) {
	if !ticks {
		return EventValues(e, cols, state...)
	}
	tick, err := TickValues(e)
	if err != nil {
		return nil, err
	}
	return EventValues(e, cols, append(tick, state...)...)
}

// causedByValue returns the event IDs ids as an Array(UUID) value.
func causedByValue(ids [][16]byte) types.Value {
	elems := make([]types.Value, len(ids))
	for i, id := range ids {
		elems[i] = types.UUIDValue(uuid.UUID(id))
	}
	return types.ArrayValue(elems)
}

// optionalValue returns the value of s as a STRING, or NULL when s holds
// none.
func optionalValue(s opt.Val[string]) types.Value {
	v, ok := s.Get()
	return optionalString(ok, v)
}

// optionalString returns the STRING value s, or NULL when has is false.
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
		keys[i], values[i] = types.StringValue(h.Name), types.StringValue(h.Value.Raw())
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
}

// ReadStreamTotals reads with look what the shards that look reads hold of
// the events of the Stream id: the counts of each shard, the oldest visible
// event of each tenant, and the next scheduled event of each tenant. Each
// shard has its own key of its counts, so look passes one for each shard
// that has events of the Stream. It passes each key through acct.
func ReadStreamTotals(look Look, acct *account.Statement, id catalog.ObjectID) (StreamTotals, error) {
	var t StreamTotals
	key := streamkey.StreamShardStatsKey(id)
	err := look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		s, err := streamkey.DecodeStreamShardStats(v)
		if err != nil {
			return err
		}
		count, size := s.Events()
		t.EventCount += count
		t.SizeBytes += size
		t.ScheduledCount += s.ScheduledCount
		t.MaxShardBytes = max(t.MaxShardBytes, size)
		return nil
	})
	if err != nil {
		return StreamTotals{}, err
	}
	ages := streamkey.StreamShardAgeSpan(id)
	err = look(ages.Start, ages.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, visibleAt, _, err := streamkey.DecodeStreamShardAgeKey(k)
		if err != nil {
			return err
		}
		if !t.HasOldest || int64(visibleAt) < t.OldestVisibleAt {
			t.HasOldest, t.OldestVisibleAt = true, int64(visibleAt)
		}
		return nil
	})
	if err != nil {
		return StreamTotals{}, err
	}
	scheds := streamkey.StreamShardSchedSpan(id)
	err = look(scheds.Start, scheds.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, at, _, err := streamkey.DecodeStreamShardSchedKey(k)
		if err != nil {
			return err
		}
		if !t.HasNextScheduled || int64(at) < t.NextScheduledAt {
			t.HasNextScheduled, t.NextScheduledAt = true, int64(at)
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
	// HasTenant is false for the events with no tenant, and Tenant and
	// TenantTypeID are the tenant ID and the tenant type of the others.
	HasTenant    bool
	Tenant       string
	TenantTypeID uint64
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
}

// ReadTenantStreamStats calls fn with what look reads of each tenant of the
// Stream id that has events: of the tenant tn alone, or of every tenant and
// of the events with no tenant for the zero ID. The keys of the lowest
// positions of the live events of the tenants on each shard name the
// tenants that have events, visible or scheduled, one key for each, so the
// read grows with the tenants and not with the events. The keys of the
// lowest positions that a Consumer holds name no tenant with live events,
// so the read skips them. It passes each key through acct.
func ReadTenantStreamStats(look Look, acct *account.Statement, id catalog.ObjectID, tn tenant.Key, fn func(TenantStreamStats) error) error {
	if s, ok := tn.Get(); ok {
		return tenantStats(look, acct, id, keyspace.ForTenant(ids.TenantTypeID(tn.TypeID()), s), fn)
	}
	owners := streamkey.StreamShardMinPosSpan(id)
	return look(owners.Start, owners.End, func(k, v []byte) error {
		if err := acct.Pass(len(k) + len(v)); err != nil {
			return err
		}
		_, _, owner, err := streamkey.DecodeStreamShardMinPosKey(k)
		if err != nil {
			return err
		}
		if _, held := owner.Consumer(); held {
			return nil
		}
		kt, err := streamkey.DecodeStreamTenantPart(v)
		if err != nil {
			return err
		}
		return tenantStats(look, acct, id, kt, fn)
	})
}

// tenantStats calls fn with what look reads of the events of the tenant kt
// of the Stream id, when it has events.
func tenantStats(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant, fn func(TenantStreamStats) error) error {
	st, found, err := readTenantStreamStats(look, acct, id, kt)
	if err != nil || !found {
		return err
	}
	return fn(st)
}

// readTenantStreamStats reads with look what the shard holds of the events
// of the tenant kt of the Stream id. found is false when the tenant has no
// events.
func readTenantStreamStats(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant) (st TenantStreamStats, found bool, err error) {
	key, err := streamkey.StreamTenantStatsKey(id, kt)
	if err != nil {
		// A tenant ID that a key cannot hold has no events.
		return TenantStreamStats{}, false, nil
	}
	var stats *streamkey.StreamTenantStats
	err = look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		s, err := streamkey.DecodeStreamTenantStats(v)
		if err != nil {
			return err
		}
		stats = &s
		return nil
	})
	if err != nil || stats == nil {
		return TenantStreamStats{}, false, err
	}
	tid, has := kt.ID()
	count, size := stats.Events()
	return TenantStreamStats{
		HasTenant: has, Tenant: tid, TenantTypeID: uint64(kt.TypeID()), EventCount: count, SizeBytes: size, ScheduledCount: stats.ScheduledCount,
		OldestVisibleAt: int64(stats.OldestVisibleAt), NextScheduledAt: int64(stats.NextScheduledAt),
	}, true, nil
}
