package queryprocessor

import (
	"context"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

var errConflict = errors.New("a transaction that committed after the snapshot of the transaction wrote into a range that the transaction read")

var errHistoryLimit = errors.Join(errConflict, errors.New("the history of the committed writes dropped an entry after the snapshot at its budget"))

type conflictError struct {
	last   logentry.LSN
	reason commitrequest.Reason
	read   txn.Conflicted
}

func conflictFields(r txn.Conflicted, b *batchRun) []dberr.FieldValue {
	var fields []dberr.FieldValue
	if b != nil && r.InStep {
		fields = append(fields, dberr.FieldInt(reasons.MetadataStepIndex, int64(r.Step)))
	}
	if !r.Named {
		return fields
	}
	n := r.Name
	if fv, ok := catalog.ObjectTypeField(n.ObjectType); ok {
		fields = append(fields, fv)
	}
	fields = append(fields, dberr.FieldIdent(reasons.MetadataObjectName, readObjectIdent(n)))
	if n.Definition || n.KeyType == "" {
		return fields
	}
	fields = append(fields, keyTypeField(n.KeyType))
	if n.KeyType == txn.KeyTypeEventName {
		return fields
	}
	if n.KeyName != "" {
		fields = append(fields, dberr.FieldIdent(reasons.MetadataKeyName, n.KeyNameIdent))
	}
	fields = append(fields, dberr.FieldMsg(reasons.MetadataRangeColumns, joinIdentsMsg(n.RangeColumnIdents)))
	if n.Path != "" {
		fields = append(fields, dberr.FieldIdent(reasons.MetadataPath, n.PathIdent))
	}
	return fields
}

func readObjectIdent(n catalog.ReadName) dberr.Ident {
	if n.FullIdent != (dberr.Ident{}) {
		return n.FullIdent
	}
	return dberr.Qualified(n.SchemaIdent, n.ObjectIdent)
}

func joinIdentsMsg(ids []dberr.Ident) dberr.Msg {
	if len(ids) == 0 {
		return dberr.Sprintf("")
	}
	out := dberr.Sprintf("%s", ids[0])
	for _, id := range ids[1:] {
		out = dberr.Sprintf("%s,%s", out, id)
	}
	return out
}

func keyTypeField(keyType string) dberr.FieldValue {
	switch keyType {
	case catalog.KeyTypePrimaryKey:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypePrimaryKey)
	case catalog.KeyTypeUnique:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeUnique)
	case catalog.KeyTypeIndex:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeIndex)
	case catalog.KeyTypeEventSeq:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeEventSeq)
	case catalog.KeyTypeVisibleAt:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeVisibleAt)
	case catalog.KeyTypeDeadLetteredAt:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeDeadLetteredAt)
	case catalog.KeyTypeOrderingKey:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeOrderingKey)
	case catalog.KeyTypeDeliveryState:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeDeliveryState)
	case txn.KeyTypeEventName:
		return dberr.Field(reasons.MetadataKeyType, txn.KeyTypeEventName)
	default:
		return dberr.Field(reasons.MetadataKeyType, "")
	}
}

func conflictRead(r txn.Conflicted) (dberr.Msg, bool) {
	if !r.Named {
		return dberr.Msg{}, false
	}
	n := r.Name
	name := readObjectIdent(n)
	switch n.ObjectType {
	case catalog.ObjectNominalType:
		return dberr.Sprintf("the definition of the type %s", name), true
	case catalog.ObjectLink:
		return dberr.Sprintf("the definition of the link %s", name), true
	case catalog.ObjectConsumer:
		if n.Definition {
			return dberr.Sprintf("the definition of the consumer %s", name), true
		}
		return dberr.Sprintf("the read of the dead letters of the consumer %s", name), true
	case catalog.ObjectQueue:
		return dberr.Sprintf("the definition of the queue %s", name), true
	case catalog.ObjectStream:
		stream := dberr.Sprintf("the stream %s", name)
		switch {
		case n.Definition:
			return dberr.Sprintf("the definition of %s", stream), true
		case n.KeyType == txn.KeyTypeEventName:
			return dberr.Sprintf("the read of an event name of %s", stream), true
		case n.KeyType == catalog.KeyTypeVisibleAt:
			return dberr.Sprintf("the read of the scheduled events of %s", stream), true
		}
		return dberr.Sprintf("the read of the events of %s", stream), true
	}
	table := dberr.Sprintf("the table %s", name)
	switch n.KeyType {
	case "":
		return dberr.Sprintf("the definition of %s", table), true
	case catalog.KeyTypePrimaryKey:
		return dberr.Sprintf("the read of %s by its primary key", table), true
	case catalog.KeyTypeUnique:
		return dberr.Sprintf("the read of %s by the unique constraint %s", table, n.KeyNameIdent), true
	case catalog.KeyTypeIndex:
		return dberr.Sprintf("the read of %s by the index %s", table, n.KeyNameIdent), true
	}
	return dberr.Sprintf("the read of %s", table), true
}

func (e conflictError) Error() string { return e.Unwrap().Error() }

func (e conflictError) Unwrap() error {
	if e.reason == commitrequest.HistoryLimit {
		return errHistoryLimit
	}
	return errConflict
}

type send func(context.Context, commitrequest.Request) (commitrequest.Answer, error)

func (p *Processor) commitCatalog(ctx context.Context, tx *txn.Tx, send send) (ver logentry.LSN, committed bool, err error) {
	if err := tx.CheckLive(); err != nil {
		return 0, false, abort(tx, err)
	}
	if tx.WroteNothing() {
		return 0, false, tx.Close()
	}
	start := p.wall.Now()
	req, failure, err := tx.Request()
	if err != nil {
		return 0, false, abort(tx, err)
	}
	req.Tenant = sharedrefs.RefTenant(tx.Tenant())
	if p.holdsShared() {
		if err = sharedData(&req, tx.PostStepSnapshot().Get, tx.SnapshotCatalog()); err != nil {
			return 0, false, abort(tx, err)
		}
	}
	if err := tx.Close(); err != nil {
		return 0, false, err
	}
	for {
		ans, err := send(ctx, req)
		if err != nil {
			return 0, false, p.fenceError(tx.Tenant(), err)
		}
		switch ans.Kind {
		case commitrequest.Aborted:
			c := conflictError{last: ans.LSN, reason: ans.Reason}
			if ans.Reason == commitrequest.Conflict {
				c.read = tx.Conflicted(ans.Read)
			}
			return 0, false, c
		case commitrequest.BuildAgain:
			if req, err = p.buildAgain(ctx, tx, req, ans.Catalog); err != nil {
				return 0, false, err
			}
			continue
		case commitrequest.Unknown:
			return 0, false, ans.Err
		case commitrequest.Committed:
		}
		if failure != nil {
			return 0, false, failure
		}
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return 0, false, err
		}
		p.metrics.TxCommitTook(p.wall.Now().Sub(start))
		ver = logentry.LSN(req.BaseCatalogVersion)
		if req.CatalogChange.IsSome() {
			ver = ans.LSN
		}
		return ver, true, nil
	}
}

func (p *Processor) buildAgain(ctx context.Context, tx *txn.Tx, req commitrequest.Request, lsn logentry.LSN) (commitrequest.Request, error) {
	committed, err := p.readLSN(ctx)
	if err != nil {
		return commitrequest.Request{}, err
	}
	if err := p.waitApplied(ctx, max(lsn, committed)); err != nil {
		return commitrequest.Request{}, err
	}
	view, err := p.storage.View()
	if err != nil {
		return commitrequest.Request{}, snapshots.StateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	b := rowwrite.Builder{Default: func(def *catalog.Table, c catalog.Column) (types.Value, error) {
		return bind.ColumnDefault(def, c, tx.Time(), p.lead)
	}}
	req, err = tx.BuildAgain(req, view, v, b)
	if err == nil && p.holdsShared() {
		err = sharedData(&req, view.Get, v.Reader(view.Get))
	}
	p.catalogs.Release(v)
	err = errors.Join(err, view.Close())
	if d, ok := errors.AsType[txn.DefinitionChanged](err); ok {
		return commitrequest.Request{}, conflictError{last: lsn, reason: commitrequest.Conflict, read: d.Read}
	}
	return req, err
}

func (p *Processor) applied(ctx context.Context, ticket logentry.Ticket) error {
	defer p.waiter.Release(ticket)
	select {
	case <-p.storage.Wait(ticket.LSN()):
	case <-p.waiter.Stopped():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func abort(tx *txn.Tx, err error) error {
	if cerr := tx.Close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}

func (p *Processor) holdsShared() bool {
	return !p.sharedRefs.IsTenantShard() && p.shardID != shardmap.MetaID
}

func sharedData(req *commitrequest.Request, get func([]byte) ([]byte, bool, error), cat catalog.Reader) error {
	tables := map[catalog.ObjectID]bool{}
	shared := func(key []byte) (bool, error) {
		id, ok := keyroute.RowDataTable(key)
		if !ok {
			return false, nil
		}
		if is, known := tables[id]; known {
			return is, nil
		}
		d, found, err := cat.Descriptor(id)
		if err != nil {
			return false, err
		}
		t, isTable := d.(*catalog.Table)
		is := found && isTable && t.Shared
		tables[id] = is
		return is, nil
	}
	var delta int64
	sizes := map[string]int64{}
	var deleted []keyspace.Span
	old := func(key []byte) (int64, error) {
		if n, ok := sizes[string(key)]; ok {
			return n, nil
		}
		if slices.ContainsFunc(deleted, func(s keyspace.Span) bool { return s.Contains(key) }) {
			return 0, nil
		}
		v, found, err := get(key)
		if err != nil || !found {
			return 0, err
		}
		return int64(len(key) + len(v)), nil
	}
	for _, m := range req.Mutations {
		var key []byte
		var size int64
		switch m := m.(type) {
		case logentry.TablePut:
			key, size = m.Key, int64(len(m.Key)+len(m.Value))
		case logentry.TableDelete:
			key = m.Key
		case logentry.TableDeleteRange:
			deleted = append(deleted, keyspace.Span{Start: m.Lower, End: m.Upper})
			continue
		default:
			continue
		}
		is, err := shared(key)
		if err != nil {
			return err
		}
		if !is {
			continue
		}
		n, err := old(key)
		if err != nil {
			return err
		}
		delta += size - n
		sizes[string(key)] = size
	}
	for i := range req.BitmapEdits {
		is, err := shared(req.BitmapEdits[i].Key)
		if err != nil {
			return err
		}
		req.BitmapEdits[i].Shared = is
	}
	req.SharedDataDelta = delta
	return nil
}
