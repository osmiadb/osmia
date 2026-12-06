package txn

import (
	"encoding/binary"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A transaction keeps its operations on the Streams until its commit, in the
// order of its statements: the events of EMIT, the deletions of TRUNCATE
// STREAM, and the deletions of PURGE TENANT in each Stream. They are no
// writes of keys: the Adjudicator applies them when it decides the commit,
// so that it gives the events their sequence numbers and times in the order
// of the commits, and checks the limits of the Streams on the state of the
// commit. So no read of the transaction sees them.
//
// The request of the commit builds the operations with its catalog: an
// event takes the limits of its Stream, and PURGE TENANT deletes the events
// of its tenant in each Stream of the catalog. The commit builds them again
// with the catalog of the commit when the catalog changed after the
// snapshot, as it builds the rows.
//
// When the transaction emits events, the values that the commit gives them
// complete its results: the request has a Finalize, which runs the function
// that Finish gave with what the Adjudicator gave the events, and then
// builds the record of the idempotency key of the transaction, whose
// response holds the completed results. Without events, the record is a
// mark, as before.

// streamOpKind is the kind of an operation of a transaction on a Stream.
type streamOpKind uint8

const (
	opEmit streamOpKind = iota + 1
	opTruncate
	opPurge
)

// streamOp is an operation of a transaction on a Stream.
type streamOp struct {
	kind streamOpKind
	// stream is the Stream of an EMIT and of a TRUNCATE STREAM, and name its
	// name with its namespace.
	stream catalog.ObjectID
	name   string
	// event is the event of an EMIT.
	event logentry.StreamEvent
	// hasTenant and tenant are the tenant of a TRUNCATE STREAM, and tenant
	// the tenant of a PURGE TENANT.
	hasTenant bool
	tenant    string
}

// Emit adds the event e to the Stream id, whose name with its namespace is
// name, at the commit of t. The Adjudicator gives the event its sequence
// number and its times then. size is the size of the event that the writes
// of t count: when the writes would grow over their limit, t fails with
// TX_TOO_LARGE, and Emit returns the failure. Emit returns the index of the
// event among the events of t, from 0.
func (t *Tx) Emit(id catalog.ObjectID, name string, e logentry.StreamEvent, size int) (int, error) {
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return 0, err
	}
	t.streamOps = append(t.streamOps, streamOp{kind: opEmit, stream: id, name: name, event: e})
	t.emits++
	t.emitBytes += int64(size)
	return t.emits - 1, nil
}

// Emits returns the number of the events that t emitted.
func (t *Tx) Emits() int { return t.emits }

// TruncateStream deletes the events of the tenant tenant of the Stream id at
// the commit of t, or its events with no tenant when hasTenant is false.
func (t *Tx) TruncateStream(id catalog.ObjectID, name string, hasTenant bool, tenant string) {
	t.streamOps = append(t.streamOps, streamOp{kind: opTruncate, stream: id, name: name, hasTenant: hasTenant, tenant: tenant})
}

// PurgeStreams deletes the events of the tenant tenant, and every key of each
// Stream that holds the tenant, in each Stream of the catalog of the commit
// of t.
func (t *Tx) PurgeStreams(tenant string) {
	t.streamOps = append(t.streamOps, streamOp{kind: opPurge, tenant: tenant})
}

// UseStream records that a statement of t used the definition of the Stream
// id, whose namespace has the name schema, and which has the name object, as
// UseTable does for a table. The conflict names the Stream.
func (t *Tx) UseStream(id catalog.ObjectID, schema, object string) {
	t.use(id, ReadName{Stream: true, Schema: schema, Object: object})
}

// StreamEvent returns the bytes of the event at the position pos of the
// Stream of key, a key of an index of the Stream, at the snapshot of t. The
// writes of t hold no event, so the event is the one at the snapshot. It
// fails at once when t failed before.
func (t *Tx) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	if err := t.Failed(); err != nil {
		return nil, err
	}
	id, _, _, err := keyspace.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	return t.snapshot.StreamEvent(logentry.StreamID(id), pos)
}

// Finish makes fn run when the Adjudicator has decided that t commits, with
// what it gave the events of t, when t emitted events. fn completes the
// results of t with them. It runs while the Adjudicator decides no other
// request, so it does a bounded amount of work, and reads no state. When it
// fails, t does not commit, and the commit returns its error.
func (t *Tx) Finish(fn func(commitrequest.Finalized) error) { t.finish = fn }

// streamOps returns the operations of t on the Streams, built in the
// catalog c of the state view.
func (t *Tx) buildStreamOps(view State, c catalog.Reader) ([]commitrequest.StreamOp, error) {
	if len(t.streamOps) == 0 {
		return nil, nil
	}
	ops := make([]commitrequest.StreamOp, 0, len(t.streamOps))
	limits := map[catalog.ObjectID]commitrequest.StreamLimits{}
	var all []*catalog.Stream
	listed := false
	for _, op := range t.streamOps {
		switch op.kind {
		case opEmit:
			l, ok := limits[op.stream]
			if !ok {
				s, err := streamDef(c, op.stream, op.name)
				if err != nil {
					return nil, err
				}
				l = streamLimits(s)
				limits[op.stream] = l
			}
			ops = append(ops, commitrequest.StreamEmit{Stream: logentry.StreamID(op.stream), Limits: l, Event: op.event})
		case opTruncate:
			if _, err := streamDef(c, op.stream, op.name); err != nil {
				return nil, err
			}
			ops = append(ops, commitrequest.StreamTruncate{Stream: logentry.StreamID(op.stream), HasTenant: op.hasTenant, Tenant: op.tenant})
		case opPurge:
			if !listed {
				var err error
				if _, all, err = objects(view, c); err != nil {
					return nil, err
				}
				listed = true
			}
			for _, s := range all {
				ops = append(ops, commitrequest.StreamPurgeTenant{Stream: logentry.StreamID(s.ID), Tenant: op.tenant})
			}
		}
	}
	return ops, nil
}

// streamDef returns the definition of the Stream id, whose name with its
// namespace is name, in the catalog c. A Stream that a statement of the
// transaction used and that c does not have was dropped after the snapshot:
// the drop wrote the definition, which the transaction read, so the commit
// conflicts before it builds the operations again. It fails with
// OBJECT_NOT_FOUND when c has no such Stream.
func streamDef(c catalog.Reader, id catalog.ObjectID, name string) (*catalog.Stream, error) {
	d, found, err := c.Descriptor(id)
	if err != nil {
		return nil, err
	}
	s, ok := d.(*catalog.Stream)
	if !found || !ok {
		return nil, catalog.NotFound("stream", name)
	}
	return s, nil
}

// streamLimits returns the limits of the events of s, as the Adjudicator
// takes them.
func streamLimits(s *catalog.Stream) commitrequest.StreamLimits {
	return commitrequest.StreamLimits{
		HasMaxAge:           s.HasMaxAge,
		MaxAgeMicros:        s.MaxAgeMicros,
		HasMaxSize:          s.HasMaxSize,
		MaxSize:             s.MaxSizeBytes,
		HasMaxSizePerTenant: s.HasMaxSizePerTenant,
		MaxSizePerTenant:    s.MaxSizePerTenantBytes,
		DropOldest:          s.OnFull == catalog.OnFullDropOldest,
	}
}

// hasEmit reports whether ops has an event.
func hasEmit(ops []commitrequest.StreamOp) bool {
	for _, op := range ops {
		if _, ok := op.(commitrequest.StreamEmit); ok {
			return true
		}
	}
	return false
}

// finalize returns the Finalize of the request of t, whose operations on the
// Streams have events: it runs the function of Finish, and then returns the
// write of the record of the idempotency key of t, when t has one.
func (t *Tx) finalize() func(commitrequest.Finalized) ([]logentry.Mutation, error) {
	finish, record, response := t.finish, t.record, t.response
	return func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
		if finish != nil {
			if err := finish(f); err != nil {
				return nil, err
			}
		}
		if record == nil {
			return nil, nil
		}
		suffix := record.Suffix
		if response != nil {
			var err error
			if suffix, err = response(); err != nil {
				return nil, err
			}
		}
		return []logentry.Mutation{logentry.TablePut{Key: record.Key, Value: fillTime(*record, f.CommitTime, suffix)}}, nil
	}
}

// fillTime returns the value that the mark m of the value LeaderTime writes
// at the commit time at, with suffix in place of the Suffix of m: as the
// Adjudicator fills such a mark.
func fillTime(m commitrequest.Mark, at time.Time, suffix []byte) []byte {
	v := uint64(at.UnixNano())
	value := make([]byte, 0, len(m.Prefix)+(1+len(m.Plus))*commitrequest.LeaderTimeBytes+len(suffix))
	value = binary.BigEndian.AppendUint64(append(value, m.Prefix...), v)
	for _, plus := range m.Plus {
		value = binary.BigEndian.AppendUint64(value, v+plus)
	}
	return append(value, suffix...)
}

// objects returns the definition of each table and of each Stream of the
// catalog c, in the order of their IDs. It finds the IDs in the descriptor
// keys of view, the state of c. Its reads are not reads of a transaction.
func objects(view State, c catalog.Reader) ([]*catalog.Table, []*catalog.Stream, error) {
	var ids []catalog.ObjectID
	err := view.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, _ []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	var tabs []*catalog.Table
	var streams []*catalog.Stream
	for _, id := range ids {
		d, found, err := c.Descriptor(id)
		if err != nil {
			return nil, nil, err
		}
		if !found {
			return nil, nil, fmt.Errorf("the object %d has a descriptor key, and the catalog has no definition of it", id)
		}
		switch d := d.(type) {
		case *catalog.Table:
			tabs = append(tabs, d)
		case *catalog.Stream:
			streams = append(streams, d)
		}
	}
	return tabs, streams, nil
}
