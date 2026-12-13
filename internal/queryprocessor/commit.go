package queryprocessor

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// errConflict is the failure of the commit of a transaction that conflicts:
// a transaction that committed after its snapshot wrote a key in a range
// that it read. Its writes are not in an entry.
var errConflict = errors.New("a transaction that committed after the snapshot of the transaction wrote into a range that the transaction read")

// errHistoryLimit is the failure of the commit of a transaction whose
// snapshot is before an entry that the history of the Adjudicator dropped at
// its budget. It is a conflict, so errors.Is reports errConflict for it too.
var errHistoryLimit = errors.Join(errConflict, errors.New("the history of the committed writes dropped an entry after the snapshot at its budget"))

// conflictError is the failure of the commit of a transaction that the
// Adjudicator aborted. It is errConflict.
type conflictError struct {
	// last is the LSN to read from: the LSN of the last entry that the
	// Adjudicator had appended when it found the conflict. The state at last
	// has the writes of each entry that the transaction conflicted with.
	last logentry.LSN
	// reason is the reason of the abort.
	reason commitrequest.Reason
	// read is the first read of the transaction that a commit after its
	// snapshot wrote into, for the reason Conflict. It is the zero
	// Conflicted when the conflict is on no read, as for the reasons of the
	// history.
	read txn.Conflicted
}

// conflictFields returns the fields of the metadata of TX_CONFLICT that name
// the read r: the table or the Stream of the read, the key of the read of a
// table, the columns that narrow its range, and its path, and, when b is not
// nil, the index of the part of the batch b that made the read: stepIndex
// for a statement, emitIndex for a structured Emit, and settlementIndex for
// a structured Settlement. A batch sends its parts in one request, so the
// index tells the client which part it is. An interactive transaction sends
// one statement at a time, and its errors have no index: b is nil. The read
// of a definition has the object alone. The read of the events of a Stream
// has no key, and has rangeColumns also when nothing narrows its range, as
// the empty string. The read of an event name of a Stream has the kind of
// its key alone, as EXPLAIN shows no row for it.
func conflictFields(r txn.Conflicted, b *batchRun) []dberr.FieldValue {
	var fields []dberr.FieldValue
	if b != nil && r.InStep {
		field, index, _ := b.part(r.Step)
		//msgcheck:allow the value is the decimal digits of the position of the part in its batch
		fields = append(fields, dberr.Field(field, strconv.Itoa(index)))
	}
	if !r.Named {
		return fields
	}
	n := r.Name
	objectType := n.ObjectType
	if objectType == "" {
		objectType = "table"
		if n.Stream {
			objectType = "stream"
		}
	}
	objectName := n.Object
	if n.Schema != "" {
		objectName = n.Schema + "." + n.Object
	}
	//msgcheck:allow the type of an object is one of a fixed set of constants
	fields = append(fields, dberr.Field(reasons.MetadataObjectType, objectType),
		//msgcheck:allow the name of a table, stream, type, or link is allowed in an error
		dberr.Field(reasons.MetadataObjectName, objectName))
	if n.Definition || !n.Stream && n.KeyType == "" {
		return fields
	}
	if n.Stream && n.KeyType != "" {
		//msgcheck:allow the kind of a key is a constant
		return append(fields, dberr.Field(reasons.MetadataKeyType, n.KeyType))
	}
	if n.Stream {
		//msgcheck:allow the names of columns are allowed in an error
		fields = append(fields, dberr.Field(reasons.MetadataRangeColumns, strings.Join(n.RangeColumns, ",")))
		if n.Path != "" {
			//msgcheck:allow a path is an alias or a name of a stream, which an error can hold
			fields = append(fields, dberr.Field(reasons.MetadataPath, n.Path))
		}
		return fields
	}
	//msgcheck:allow the kind of a key is a constant of the list of the kinds that EXPLAIN shows
	fields = append(fields, dberr.Field(reasons.MetadataKeyType, n.KeyType))
	if n.KeyName != "" {
		//msgcheck:allow the name of a constraint, an index, or a column is allowed in an error
		fields = append(fields, dberr.Field(reasons.MetadataKeyName, n.KeyName))
	}
	//msgcheck:allow the names of columns are allowed in an error
	fields = append(fields, dberr.Field(reasons.MetadataRangeColumns, strings.Join(n.RangeColumns, ",")))
	if n.Path != "" {
		//msgcheck:allow a path is an alias or a name of a table and names of columns, which an error can hold
		fields = append(fields, dberr.Field(reasons.MetadataPath, n.Path))
	}
	return fields
}

// conflictRead returns the words that name the read r in the message of
// TX_CONFLICT, such as "the read of the table public.t by its primary key",
// or "the read of the events of the stream public.s", or "" when r has no
// name.
func conflictRead(r txn.Conflicted) string {
	if !r.Named {
		return ""
	}
	n := r.Name
	switch n.ObjectType {
	case "type":
		return "the definition of the type " + n.Schema + "." + n.Object
	case "link":
		return "the definition of the link " + n.Object
	}
	if n.Stream {
		stream := "the stream " + n.Schema + "." + n.Object
		switch {
		case n.Definition:
			return "the definition of " + stream
		case n.KeyType == txn.KeyTypeEventName:
			return "the read of an event name of " + stream
		}
		return "the read of the events of " + stream
	}
	table := "the table " + n.Schema + "." + n.Object
	switch n.KeyType {
	case "":
		return "the definition of " + table
	case catalog.KeyTypePrimaryKey:
		return "the read of " + table + " by its primary key"
	case catalog.KeyTypeUnique:
		return "the read of " + table + " by the unique constraint " + n.KeyName
	case catalog.KeyTypeIndex:
		return "the read of " + table + " by the index " + n.KeyName
	}
	return "the read of " + table
}

func (e conflictError) Error() string { return e.Unwrap().Error() }

// Unwrap returns errHistoryLimit for an abort at the budget of the history,
// and errConflict for the other aborts.
func (e conflictError) Unwrap() error {
	if e.reason == commitrequest.HistoryLimit {
		return errHistoryLimit
	}
	return errConflict
}

// send sends a commit request to the Adjudicator: at the same time as the
// other runs, or in a run alone.
type send func(context.Context, commitrequest.Request) (commitrequest.Answer, error)

// commit commits tx, and returns when the State Machine applied its entry. It
// sends the commit request of tx with send. A transaction that wrote nothing
// sends no request, and never conflicts.
//
// The request holds the reads of tx and of the checks of its preconditions
// on its snapshot. commit fails with conflictError when an entry after the
// snapshot wrote into one of them, or dropped a table that tx used, and when
// the Adjudicator no longer knows what such an entry wrote. When a
// precondition does not hold, the request has no write, and commit fails
// with the error of the precondition only when the request does not
// conflict. A table that tx used and another transaction dropped makes the
// statement that used it fail in the commit order, also when the statement
// read no key of the table. The batch of tx then runs again.
//
// When the catalog changed after the snapshot, and the request does not
// conflict, the Adjudicator answers BuildAgain. commit then builds the writes
// of tx again from its rows, with the new catalog, and sends the request
// again. It does not read again. A change of a definition that the writes
// cannot follow without reads, such as the drop of a column that tx read,
// makes the commit fail with conflictError, as a drop of the table does.
//
// The entry joins the group of the entries that the Journal makes durable
// together, so the commits that arrive together share one sync.
func (p *Processor) commit(ctx context.Context, tx *txn.Tx, send send) error {
	_, _, err := p.commitCatalog(ctx, tx, send)
	return err
}

func (p *Processor) commitCatalog(ctx context.Context, tx *txn.Tx, send send) (ver logentry.LSN, committed bool, err error) {
	if err := tx.Failed(); err != nil {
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
	if err := tx.Close(); err != nil {
		return 0, false, err
	}
	for {
		ans, err := send(ctx, req)
		if err != nil {
			return 0, false, err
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
		// Each entry keeps more old versions for the live snapshots, so the
		// snapshots that passed their limit end here.
		p.snapshots.expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return 0, false, err
		}
		p.metrics.TxCommitTook(p.wall.Now().Sub(start))
		ver = req.Catalog
		if req.ChangesCatalog {
			ver = ans.LSN
		}
		return ver, true, nil
	}
}

// buildAgain returns req, the request of tx, with the writes of tx built
// again with the catalog at lsn, which the answer BuildAgain gave. It
// confirms the leadership with readLSN, waits until the State Machine
// applied the entry at lsn and the entries that readLSN gave, and reads the
// catalog of the last state that it applied: the catalog of lsn, or of a
// later version. The new request has the version of that catalog. The rows
// that tx wrote give their writes again through the table access, and tx
// reads no row again. A column that the catalog added has its DEFAULT at the
// transaction time of tx in a row that tx inserted. When a change of a
// definition conflicts with tx, buildAgain fails with conflictError, which
// names the definition, and with the LSN to read from at lsn: the batch runs
// again on a state with the change.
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
		return commitrequest.Request{}, stateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	b := access.Builder{Default: func(def *catalog.Table, c catalog.Column) (types.Value, error) {
		return bind.ColumnDefault(def, c, tx.Time(), p.lead)
	}}
	req, err = tx.BuildAgain(req, view, v, b)
	p.catalogs.Release(v)
	if cerr := view.Close(); err == nil {
		err = cerr
	}
	if d, ok := errors.AsType[txn.DefinitionChanged](err); ok {
		return commitrequest.Request{}, conflictError{last: lsn, reason: commitrequest.Conflict, read: d.Read}
	}
	return req, err
}

// applied waits until the State Machine applied the entry of ticket, which
// the Journal committed, and then releases the commit of the entry in the
// Adjudicator. When StopWaiting ends the wait first, applied returns nil:
// the entry is committed, and a later start applies it.
func (p *Processor) applied(ctx context.Context, ticket logentry.Ticket) error {
	defer p.adj.Release(ticket)
	select {
	case <-p.storage.Wait(ticket.LSN()):
	case <-p.adj.Stopped():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// abort closes tx, which failed with err, and returns err.
func abort(tx *txn.Tx, err error) error {
	if cerr := tx.Close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}
