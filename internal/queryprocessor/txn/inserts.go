package txn

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Leader gives a transaction what the leader gives outside the snapshot: the
// object IDs of the new objects, and the numbers of the counters of the
// AUTO_INCREMENT columns. Neither is a read of the transaction.
type Leader interface {
	// NewObjectID returns an object ID that the instance never gave.
	NewObjectID() (uint64, error)
	// TakeNumber returns the next number of the counter that the mark m
	// writes, a number that the counter never gave, or 0 when the counter
	// gave limit, its highest number, to a transaction whose snapshot is at
	// the LSN snapshot. It fails with commitrequest.CounterDeleted when an
	// entry after snapshot deleted the counter, and when ctx ends before it
	// reads a counter that the leader does not hold.
	TakeNumber(ctx context.Context, m commitrequest.Mark, limit uint64, snapshot logentry.LSN) (uint64, error)
	// RaiseCounter raises the counter of the mark m to n, when the counter
	// gave no number as high as n, so that it gives the numbers after n. It
	// fails as TakeNumber does.
	RaiseCounter(ctx context.Context, m commitrequest.Mark, limit, n uint64) error
}

// counterUse is a counter that the statements of a transaction took numbers
// from or raised.
type counterUse struct {
	// mark is the mark that writes the counter at the commit.
	mark commitrequest.Mark
	// taken is the highest number that the transaction took from the
	// counter, and saved the highest one of those that Unsaved returned.
	taken, saved uint64
	// internal is true for internal row_id_counter uses whose numbers never
	// leave the DB and therefore do not require SaveNumbers on interactive
	// transactions.
	internal bool
}

// inserted is the last row that a transaction added to a table, with the
// definition of the table that the row has.
type inserted struct {
	def    *catalog.Table
	values []types.Value
}

// TakeNumber returns the next number of the counter of the mark m, which
// writes a counter with the value commitrequest.Counter, or 0 when the
// counter gave limit, its highest number. The number is not a read of t.
// The commit of t writes the counter with m, so the counter in the state
// after the commit is at the number or above it. The account counts the
// mark as a write of the key of m once. TakeNumber fails when t failed
// before, and with TX_TOO_LARGE as Put does.
//
// When an entry after the snapshot of t deleted the counter, such as the
// entry of PURGE TENANT, the counter gives its numbers from 1 again, and
// the snapshot can still have rows with them. t then cannot commit, and
// TakeNumber fails with TX_CONFLICT, joined with the
// commitrequest.CounterDeleted of the leader.
func (t *Tx) TakeNumber(m commitrequest.Mark, limit uint64) (uint64, error) {
	u, err := t.counter(m)
	if err != nil {
		return 0, err
	}
	n, err := t.lead.TakeNumber(t.acct.Request().Context(), m, limit, t.snapshot.LSN())
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return 0, errors.Join(dberr.New(reasons.TxConflict, "the transaction committed nothing, because an entry after its snapshot deleted the counter of an AUTO_INCREMENT column, whose numbers the rows of its snapshot can still have; run the transaction again from its begin"), err)
	}
	if err != nil {
		return 0, err
	}
	u.taken = max(u.taken, n)
	return n, nil
}

// RaiseCounter raises the counter of the mark m to n, as Leader.RaiseCounter
// does. A statement of t writes the number n itself. The commit of t writes
// the counter with m, as for TakeNumber.
func (t *Tx) RaiseCounter(m commitrequest.Mark, limit, n uint64) error {
	if _, err := t.counter(m); err != nil {
		return err
	}
	return t.lead.RaiseCounter(t.acct.Request().Context(), m, limit, n)
}

var rowIDCounterPrefix = func() []byte {
	field := (&internalv1.RowIdCounter{}).ProtoReflect().Descriptor().Fields().ByName("highest_row_id")
	return protowire.AppendTag(nil, field.Number(), protowire.VarintType)
}()

// RowIDCounterMark returns the commitrequest.Mark that writes a RowIdCounter
// value at key (of kind keys.RowIdCounter) with commitrequest.Counter.
func RowIDCounterMark(key []byte) commitrequest.Mark {
	return commitrequest.Mark{Key: key, Prefix: rowIDCounterPrefix, Value: commitrequest.Counter}
}

// TakeRowID allocates the next monotonic uint64 row ID (1..math.MaxUint64) for
// tableID and ten, failing with VALUE_OUT_OF_RANGE once the counter has reached
// math.MaxUint64. Row IDs are internal and never leave the DB, so TakeRowID
// does not enqueue the counter for SaveNumbers on interactive transactions.
func (t *Tx) TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error) {
	key, err := keyspace.RowIdCounterKey(uint64(tableID), ten)
	if err != nil {
		return 0, err
	}
	m := RowIDCounterMark(key)
	u, err := t.counter(m)
	if err != nil {
		return 0, err
	}
	u.internal = true
	n, err := t.lead.TakeNumber(t.acct.Request().Context(), m, math.MaxUint64, t.snapshot.LSN())
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return 0, errors.Join(dberr.New(reasons.TxConflict, "the transaction committed nothing, because an entry after its snapshot deleted the row ID counter of the table; run the transaction again from its begin"), err)
	}
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the row ID counter of the table reached its maximum value %d and has no row ID for the row", uint64(math.MaxUint64)))
	}
	u.taken = max(u.taken, n)
	return n, nil
}

// counter returns the use of the counter of the mark m by t. The first use
// counts the mark as a write in the account.
func (t *Tx) counter(m commitrequest.Mark) (*counterUse, error) {
	if err := t.acct.Err(); err != nil {
		return nil, err
	}
	if m.Value != commitrequest.Counter {
		return nil, fmt.Errorf("the mark of a counter has the value %d, and a counter needs the value of a counter", m.Value)
	}
	if u, ok := t.counters[string(m.Key)]; ok {
		return u, nil
	}
	if err := t.acct.WriteOfSize(m.Key, counterSize(m)); err != nil {
		return nil, err
	}
	u := &counterUse{mark: m}
	if t.counters == nil {
		t.counters = map[string]*counterUse{}
	}
	t.counters[string(m.Key)] = u
	t.counterOrder = append(t.counterOrder, u)
	return u, nil
}

// counterSize returns the largest size of the value that the mark m of a
// counter fills.
func counterSize(m commitrequest.Mark) int {
	return len(m.Prefix) + binary.MaxVarintLen64 + len(m.Suffix)
}

// Unsaved returns a save of the highest number that t took from each
// counter since the last call, and none for a counter that t took no new
// number from. A statement of an interactive transaction shows its result
// before the commit, so the caller saves these numbers before it returns
// the result.
func (t *Tx) Unsaved() []commitrequest.Save {
	var saves []commitrequest.Save
	for _, u := range t.counterOrder {
		if u.internal {
			continue
		}
		if u.taken > u.saved {
			saves = append(saves, commitrequest.Save{Mark: u.mark, Number: u.taken})
			u.saved = u.taken
		}
	}
	return saves
}

// counterMarks returns the mark of each counter that t used, in the order of
// their first uses.
func (t *Tx) counterMarks() []commitrequest.Mark {
	marks := make([]commitrequest.Mark, len(t.counterOrder))
	for i, u := range t.counterOrder {
		marks[i] = u.mark
	}
	return marks
}

// Inserted records that a statement of t added the row values to the table
// def. LastInserted then returns the row, until t adds another row to the
// table. t keeps values, so the caller does not change them.
func (t *Tx) Inserted(def *catalog.Table, values []types.Value) {
	if t.inserted == nil {
		t.inserted = map[catalog.ObjectID]inserted{}
	}
	t.inserted[def.ID] = inserted{def: def, values: values}
}

// LastInserted returns the last row that the statements of t added to the
// table id, with the definition of the table that the row has, and false
// when they added no row to it.
func (t *Tx) LastInserted(id catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	r, ok := t.inserted[id]
	return r.def, r.values, ok
}
