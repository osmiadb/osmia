package rowwrite

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Builder builds the writes of a transaction again with the definitions of
// a newer catalog, for txn.Tx.BuildAgain. Default returns the value of the
// DEFAULT of the column c of the table def, at the transaction time of the
// transaction, or NULL when c has no DEFAULT: the value of a column that
// the definition of the commit added, in a row that the transaction
// inserted, as an INSERT after the change of the definition writes it. The
// columns of the events of a Stream or a Queue take it as a table of those
// columns, for an event that the transaction emitted.
//
// A row of the commit is the last write of the transaction to its key,
// decoded with the definition of the commit: a field of a column that the
// definition does not have is skipped, a field of a Struct takes the field
// with the same ID, and a column that the definition added has the value of
// the rows that were there when it was added. A row that the transaction
// inserted has the DEFAULT of such a column instead. The row before the
// transaction at the key, which the change removes, decodes the same way.
type Builder struct {
	Default func(def *catalog.Table, c catalog.Column) (types.Value, error)
}

var _ txn.Builder = Builder{}

// rebuiltRow is the writer of the rows that Rows builds again: the row
// that a write was in a change, or the error of a defect of the caller.
const rebuiltRow = "a row that the transaction wrote"

// Rows writes the changes of the rows of the table of r to w, built with
// the definition def, through the changeWriter of the table, as txn.Builder
// says. The change of a row is from the row before the transaction at the
// key of its origin to its last write: the row of an UPDATE pairs with the
// row that it changed, also after it moved it to another key, and keeps its
// row ID. A row before the transaction that no write took is removed, and
// a row that the transaction inserted is added. It fails with
// txn.ErrNewRule when def has an ENFORCED link that points to the table that
// the definition of r does not have, and a change takes away the key that
// the link names: the primary key of a row, or a tuple of a UNIQUE
// constraint. The commit checks the link only with a read.
func (b Builder) Rows(r txn.Rows, def *catalog.Table, changes []txn.RowChange, before func([]byte) ([]byte, bool, error), w txn.RowWriter) error {
	rw, ok := r.(*rows)
	if !ok {
		return fmt.Errorf("build the rows of the table %d again: the rows are of the type %T, which package access does not build", def.ID, r)
	}
	old := rw.t.Def
	t := codec.Prepare(catalog.TableRef{Def: def, Name: rw.t.Name, NameIdent: rw.t.NameIdent})
	t.Tenant = rw.t.Tenant
	removed := map[string]*codec.Row{}
	for _, ch := range changes {
		value, found, err := before(ch.Key)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		values, rowID, err := t.DecodeRowWithID(ch.Key, value)
		if err != nil {
			return err
		}
		oldRow := codec.NewRow(values, ch.Key, rowID, false, nil)
		removed[string(ch.Key)] = &oldRow
	}
	var out []Change
	for _, ch := range changes {
		if ch.Deleted {
			if _, had := removed[string(ch.Key)]; !had {
				// The transaction inserted the row and removed it. The
				// delete of its key stays a write.
				if err := w.DeleteRow(ch.Key, &rows{t: &t, from: ch.Origin}); err != nil {
					return err
				}
			}
			continue
		}
		next, err := b.row(&t, old, ch)
		if err != nil {
			return err
		}
		c := Change{New: next, N: -1}
		if prev, ok := removed[string(ch.Origin)]; ok && ch.Origin != nil && (!catalog.HasRowIDs(def) || prev.RowID() == next.RowID()) {
			c.Old = prev
			delete(removed, string(ch.Origin))
		}
		out = append(out, c)
	}
	for _, ch := range changes {
		if prev, ok := removed[string(ch.Key)]; ok {
			out = append(out, Change{Old: prev, N: -1})
		}
	}
	for _, l := range newLinks(old, def) {
		for _, c := range out {
			if c.Old == nil {
				continue
			}
			_, sameTenant, err := changeTenant(def, rw.t.NameIdent, c)
			if err != nil {
				return err
			}
			_, taken, err := takesKey(def, l.TargetUnique, c, sameTenant)
			if err != nil {
				return err
			}
			if taken {
				return txn.ErrNewRule
			}
		}
	}
	sets, err := uniqueEntrySets(def)
	if err != nil {
		return err
	}
	cw, err := newChangeWriter(w, nil, &t, sets)
	if err != nil {
		return err
	}
	prep, err := cw.prepare(out)
	if err != nil {
		return err
	}
	for i, c := range out {
		if err := cw.remove(c, prep[i]); err != nil {
			return err
		}
	}
	written := make([][]writtenEntry, len(sets))
	for i, c := range out {
		if c.New == nil {
			continue
		}
		if err := cw.rebuilt(c, prep[i], written); err != nil {
			return err
		}
	}
	return nil
}

// row returns the row of the put ch, which the definition old encoded, for
// the table t with the definition of the commit. A row that the transaction
// inserted has the DEFAULT of each column that old does not have. The row
// keeps its row ID when t has row IDs.
func (b Builder) row(t *codec.Table, old *catalog.Table, ch txn.RowChange) (*codec.Row, error) {
	values, rowID, err := t.DecodeRowWithID(ch.Key, ch.Value)
	if err != nil {
		return nil, err
	}
	if ch.Origin == nil {
		if err := b.defaults(t.Def, old, values); err != nil {
			return nil, err
		}
	}
	next, err := codec.Encode(*t, values)
	if err != nil {
		return nil, err
	}
	if catalog.HasRowIDs(t.Def) {
		if rowID == 0 {
			return nil, fmt.Errorf("build a row of the table %d again: the table has row IDs, and the row has no row ID", t.Def.ID)
		}
		next = next.WithRowID(rowID)
	}
	return &next, nil
}

// defaults sets in values, a row of def, the DEFAULT of each column of def
// that old does not have.
func (b Builder) defaults(def, old *catalog.Table, values []types.Value) error {
	for pos, c := range def.Columns {
		if _, had := old.ColumnIndex(c.ID); had {
			continue
		}
		v, err := b.Default(def, c)
		if err != nil {
			return err
		}
		values[pos] = v
	}
	return nil
}

// Event builds the typed columns of the event e of s again with s.Events,
// the definition of the events of the commit, as txn.Builder says: they
// decode with s.Events as a read of the event does, and each column that
// old, the definition that built them, does not have takes the DEFAULT of
// Default, as a row that the transaction inserted does. It fails with
// txn.ErrNewRule when s.Events has a CHECK constraint that old does not
// have: the commit evaluates no condition. The values then follow NOT NULL
// and the rules of their types, as the values of an EMIT do, and so a
// column that does not allow NULL and has no DEFAULT fails with
// NOT_NULL_VIOLATION. It fails with SIZE_LIMIT_EXCEEDED when the event
// grows over the limit of an event.
func (b Builder) Event(old *catalog.EventSchema, s catalog.StreamRef, e logentry.StreamEvent) (logentry.StreamEvent, error) {
	def := s.Events
	for _, c := range def.Checks {
		if !slices.ContainsFunc(old.Checks, func(o catalog.Check) bool { return o.ID == c.ID }) {
			return logentry.StreamEvent{}, txn.ErrNewRule
		}
	}
	values := make([]types.Value, len(def.Columns))
	if err := codec.DecodeEventColumnsInto(def.Columns, nil, e.Payload.Bytes(), values); err != nil {
		return logentry.StreamEvent{}, err
	}
	var t *catalog.Table
	for pos, c := range def.Columns {
		if _, had := old.ColumnIndex(c.ID); had {
			continue
		}
		if t == nil {
			t = catalog.NewTable(s.ID)
			t.Columns = def.Columns
		}
		v, err := b.Default(t, c)
		if err != nil {
			return logentry.StreamEvent{}, err
		}
		values[pos] = v
	}
	if err := codec.CheckEventColumns(s, values); err != nil {
		return logentry.StreamEvent{}, err
	}
	payload, err := codec.EncodeEventColumns(def.Columns, values)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	headerBytes, err := codec.CheckHeaders(e.Headers)
	if err != nil {
		return logentry.StreamEvent{}, err
	}
	if err := codec.CheckEventSize(s, len(payload)+headerBytes); err != nil {
		return logentry.StreamEvent{}, err
	}
	e.Payload = logentry.NewEventBytes(payload)
	return e, nil
}

// Truncation fails with txn.ErrNewRule when def has an ENFORCED link that
// points to the table that old, the definition whose links a TRUNCATE TABLE
// checked, does not have: the commit checks the link only with a read.
func (Builder) Truncation(old, def *catalog.Table) error {
	if len(newLinks(old, def)) > 0 {
		return txn.ErrNewRule
	}
	return nil
}

// newLinks returns the ENFORCED links of def that point to the table and
// that old does not have as ENFORCED links to the same key. A link that is
// not ENFORCED puts no rule on the rows of the table that it points to.
func newLinks(old, def *catalog.Table) []catalog.IncomingTableLink {
	var out []catalog.IncomingTableLink
	for _, l := range def.IncomingTableLinks {
		if l.Enforced && !slices.ContainsFunc(old.IncomingTableLinks, func(o catalog.IncomingTableLink) bool {
			return o.Table == l.Table && o.Link == l.Link && o.Enforced && o.TargetUnique == l.TargetUnique
		}) {
			out = append(out, l)
		}
	}
	return out
}

func keepOtherCounter(*catalog.Table, []byte) (bool, error) { return true, nil }

var counterKeyChecks = keys.NewTable(keys.Cases[func(def *catalog.Table, key []byte) (bool, error)]{
	RowIdCounter: func(def *catalog.Table, _ []byte) (bool, error) {
		return catalog.HasRowIDs(def), nil
	},
	AutoIncrement: func(def *catalog.Table, key []byte) (bool, error) {
		_, col, _, err := tablekey.DecodeAutoIncrementKey(key, def.TenantTypeID())
		if err != nil {
			return false, err
		}
		pos, found := def.ColumnIndex(catalog.ColumnID(col))
		return found && def.Columns[pos].AutoIncrement, nil
	},
	TableRow:          keepOtherCounter,
	IndexEntry:        keepOtherCounter,
	UniqueEntry:       keepOtherCounter,
	IdempotencyKey:    keepOtherCounter,
	Job:               keepOtherCounter,
	StatementStats:    keepOtherCounter,
	Descriptor:        keepOtherCounter,
	Name:              keepOtherCounter,
	IdCounter:         keepOtherCounter,
	ConsumerState:     keepOtherCounter,
	Role:              keepOtherCounter,
	Grant:             keepOtherCounter,
	Token:             keepOtherCounter,
	Issuer:            keepOtherCounter,
	TokenHash:         keepOtherCounter,
	ClusterState:      keepOtherCounter,
	StreamEnd:         keepOtherCounter,
	ColumnarPart:      keepOtherCounter,
	ColumnarWatermark: keepOtherCounter,
	ShardMap:          keepOtherCounter,
	RowIdMap:          keepOtherCounter,
	ColumnarMark:      keepOtherCounter,
	StreamEvent:       keepOtherCounter,
	StreamMeta:        keepOtherCounter,
	ScheduleState:     keepOtherCounter,
	TenantFence:       keepOtherCounter,
	OutboxMeta:        keepOtherCounter,
	OutboxPayload:     keepOtherCounter,
	InboxDedup:        keepOtherCounter,
	RetiredDedup:      keepOtherCounter,
	ControlState:      keepOtherCounter,
	DatabaseId:        keepOtherCounter,
	TenantStats:       keepOtherCounter,
	CompletedEvent:    keepOtherCounter,
	JobProgress:       keepOtherCounter,
})

// Counter reports whether the table def keeps the counter at key: a counter
// of an AUTO_INCREMENT column that def has, or the counter of the row IDs of
// a table with row IDs. It keeps every other counter.
func (Builder) Counter(def *catalog.Table, key []byte) (bool, error) {
	kind, _, _ := keyspace.GroupID(key)
	return counterKeyChecks.Get(kind)(def, key)
}

// rebuilt checks the new row of the change c, which keeps its row ID, as
// sized does, and writes what c gives it.
func (cw *changeWriter) rebuilt(c Change, pc preparedChange, written [][]writtenEntry) error {
	held := cw.scope()
	defer held.release()
	ec, err := cw.sized(c, pc, dberr.Sprintf(rebuiltRow), held)
	if err != nil {
		return err
	}
	return cw.add(c, pc, ec, written)
}
