package txn

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// An EMIT ASYNC INTO gives each of its events to the transaction as an
// operation on the outbox of the shard of the transaction (EmitAsync),
// which the Adjudicator applies at the commit: it gives the event its
// emitted_at, and holds it until the receiver stored it. The events count
// among the events of the transaction, in the order of its operations, so
// that the commit completes the RETURNING of an EMIT ASYNC INTO as of an
// EMIT.
//
// The Adjudicator checks the limits of the outbox at the commit. A
// statement checks them too, on the counts of the outbox at the snapshot of
// the transaction and the events of the transaction, so that a dry run and
// a statement of an interactive transaction before its commit fail as the
// commit would. The check reads the counts without recording a read: the
// commit decides the limits on the counts of its entry, so a transaction
// that emits does not conflict with another that emits.

// EmitAsync adds the event e of an EMIT ASYNC INTO to the outbox of the
// shard of t at its commit, for the receiver dst and the target Stream or
// Queue id, of the kind kind, whose namespace is schema, whose name in
// it is object, and whose name with its namespace is name. The writes of t
// count what the commit writes for the event. It fails with
// TENANT_QUOTA_EXCEEDED or BUFFER_FULL when the outbox would hold more than
// its limits with the event, and with TX_TOO_LARGE when the writes would
// grow over their limit.
func (t *Tx) EmitAsync(id catalog.ObjectID, kind catalog.ObjectKind, name, schema, object string, nameIdent, schemaIdent, objectIdent dberr.Ident, dst keyspace.Tenant, e logentry.StreamEvent) (Emitted, error) {
	src := KeyTenant(t.Tenant())
	op := &opEmitAsync{stream: id, name: name, nameIdent: nameIdent, objectKind: kind, event: e, src: src, dst: dst, schema: schema, object: object, schemaIdent: schemaIdent, objectIdent: objectIdent}
	emit := outboxEmit(op, 0)
	size := commitrequest.OutboxEventSize(emit.Payload)
	g := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: emit.Target}
	counted, err := t.checkOutbox(g, size, dberr.Sprintf("%s %s", dberr.IdentOf(kind), nameIdent))
	if err != nil {
		return Emitted{}, err
	}
	writes, err := emit.MaxWrites(src)
	if err != nil {
		return Emitted{}, err
	}
	if err := t.writeStreamOp(writes); err != nil {
		return Emitted{}, err
	}
	if t.events.outbox == nil {
		t.events.outbox = map[string]uint64{}
	}
	for _, key := range counted {
		t.events.outbox[key] += size
	}
	t.events.ops = append(t.events.ops, op)
	t.events.emits++
	return Emitted{Index: t.events.emits - 1}, nil
}

// checkOutbox fails when the outbox would hold more than its limits with an
// event of size bytes in the group g, whose target is the object target:
// the bytes of the group and of its sender at the snapshot of t and of the
// events of t. It returns the keys of the counts that the event counts in.
func (t *Tx) checkOutbox(g outboxkey.OutboxGroup, size uint64, target dberr.Msg) ([]string, error) {
	groupKey, err := outboxkey.OutboxGroupKey(g)
	if err != nil {
		return nil, err
	}
	senderKey, err := outboxkey.OutboxSenderStatsKey(g.Src)
	if err != nil {
		return nil, err
	}
	groupBytes, err := t.heldOutbox(groupKey, func(v []byte) (uint64, error) {
		m, err := outboxkey.DecodeOutboxGroupMeta(v)
		return m.PendingBytes, err
	})
	if err != nil {
		return nil, err
	}
	senderBytes, err := t.heldOutbox(senderKey, func(v []byte) (uint64, error) {
		s, err := outboxkey.DecodeOutboxStats(v)
		return s.Bytes, err
	})
	if err != nil {
		return nil, err
	}
	lim := t.events.outboxLimits
	over := func(used, limit uint64) bool { return size > limit || used > limit-size }
	switch {
	case over(groupBytes, lim.Group):
		return nil, outboxFull(reasons.TenantQuotaExceeded, dberr.Sprintf("the sender holds %d bytes of events of EMIT ASYNC INTO for the receiver of the %s that are not delivered, and an event of %d bytes would pass the limit of %d bytes of one receiver and target; wait until the receiver stores them", groupBytes, target, size, lim.Group))
	case g.Src.HasTenant() && over(senderBytes, lim.Sender):
		return nil, outboxFull(reasons.TenantQuotaExceeded, dberr.Sprintf("the sender tenant holds %d bytes of events of EMIT ASYNC INTO that are not delivered, and an event of %d bytes would pass the limit of %d bytes; wait until the receivers store them", senderBytes, size, lim.Sender))
	case !g.Src.HasTenant() && over(senderBytes, lim.Global):
		return nil, outboxFull(reasons.BufferFull, dberr.Sprintf("the Global Shard holds %d bytes of events of EMIT ASYNC INTO that are not delivered, and an event of %d bytes would pass the limit of %d bytes; wait until the receivers store them", senderBytes, size, lim.Global))
	}
	return []string{string(groupKey), string(senderKey)}, nil
}

// heldOutbox returns the bytes of the count of the outbox at key: the
// bytes that bytesOf reads from its value at the snapshot of t, and the
// bytes of the events of t. It does not record the read: the commit decides
// the limits on the counts of its entry.
func (t *Tx) heldOutbox(key []byte, bytesOf func([]byte) (uint64, error)) (uint64, error) {
	v, found, err := t.Lookup(key)
	if err != nil || !found {
		return t.events.outbox[string(key)], err
	}
	n, err := bytesOf(v)
	if err != nil {
		return 0, err
	}
	return n + t.events.outbox[string(key)], nil
}

// outboxFull returns the error of an EMIT ASYNC INTO that a limit of the
// outbox has no room for.
func outboxFull(reason reasons.Error, msg dberr.Msg) error {
	return dberr.NewMsg(reason, msg, dberr.Field(reasons.MetadataLimit, "outbox"))
}

// outboxEmit returns the OutboxEmit of the operation op of an EMIT ASYNC
// INTO, whose event the catalog version version built.
func outboxEmit(op *opEmitAsync, version logentry.LSN) commitrequest.OutboxEmit {
	e := op.event
	kind := outboxkey.OutboxTargetStream
	if op.objectKind == catalog.KindQueue {
		kind = outboxkey.OutboxTargetQueue
	}
	headers := make([]outboxkey.OutboxHeader, len(e.Headers))
	for i, h := range e.Headers {
		headers[i] = outboxkey.OutboxHeader{Name: h.Name, Value: h.Value}
	}
	return commitrequest.OutboxEmit{
		Dst: op.dst, Target: op.stream, TargetKind: kind, TargetSchema: op.schema, TargetName: op.object,
		TargetSchemaIdent: op.schemaIdent, TargetNameIdent: op.objectIdent,
		Payload: outboxkey.OutboxPayload{
			EventID: e.EventID, CatalogVersion: ids.CatalogVersion(version), OrderingKey: orderingKeyOf(e),
			Headers: headers, Columns: e.Payload, CausedBy: e.CausedBy,
		},
	}
}

// orderingKeyOf returns the ordering key of the event e, when it has one.
func orderingKeyOf(e logentry.StreamEvent) opt.Val[string] {
	if !e.HasOrderingKey {
		return opt.None[string]()
	}
	return opt.Some(e.OrderingKey)
}
