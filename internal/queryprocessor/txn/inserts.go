package txn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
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
	// writes, a number that the counter never gave and that is above
	// floor, or 0 when that number would be above limit, the highest number
	// of the counter, to a transaction whose snapshot is at the LSN
	// snapshot. It fails with commitrequest.CounterDeleted when an entry
	// after snapshot deleted the counter, and when ctx ends before it reads
	// a counter that the leader does not hold.
	TakeNumber(ctx context.Context, m commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN) (uint64, error)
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
	// raised is true when a statement raised the counter through the
	// leader, as a value that it wrote does.
	raised bool
	// floor is the number to which the commit raises the counter, or 0, and
	// limit the highest number of the counter when floor is not 0.
	floor, limit uint64
	// internal is true for internal row_id_counter uses whose numbers never
	// leave the DB and therefore do not require SaveNumbers on interactive
	// transactions.
	internal bool
}

// idle reports whether the commit writes nothing for u: the transaction took
// no number, raised nothing, and raises nothing at the commit, such as after
// a PURGE TENANT that deleted the counter took its floor away.
func (u *counterUse) idle() bool { return u.taken == 0 && !u.raised && u.floor == 0 }

// inserted is the last row that a transaction added to a table, with the
// definition of the table that the row has.
type inserted struct {
	def    *catalog.Table
	values []types.Value
}

// TakeNumber returns the next number of the counter of the mark m, which
// writes a counter with the value commitrequest.Counter, or 0 when the
// counter gave limit, its highest number. The number is above the floor to
// which t raises the counter at its commit. The number is not a read of t.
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
	n, err := t.lead.TakeNumber(t.acct.Request().Context(), m, limit, u.floor, t.snapshot.LSN())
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
	u, err := t.counter(m)
	if err != nil {
		return err
	}
	u.raised = true
	return t.lead.RaiseCounter(t.acct.Request().Context(), m, limit, n)
}

// RaiseOnCommit raises the counter of the mark m, whose highest number is
// limit, to n at the commit of t, when the counter gave no number as high as
// n: SET AUTO_INCREMENT. n is from 1 up to limit. The counter of the leader
// stays as it is until the commit, so a transaction that does not commit
// raises nothing. The numbers that t takes from the counter after it are
// above n. The commit of t writes the counter with m, as for TakeNumber.
func (t *Tx) RaiseOnCommit(m commitrequest.Mark, limit, n uint64) error {
	if n == 0 || n > limit {
		return fmt.Errorf("raise a counter to %d, outside 1 to its highest number %d", n, limit)
	}
	u, err := t.counter(m)
	if err != nil {
		return err
	}
	u.floor, u.limit = max(u.floor, n), limit
	return nil
}

// dropFloors takes away the floor of each counter whose key is in the
// ranges of the deletes deletes: the entry deletes the counter, so the
// commit does not raise it. A delete of PURGE TENANT deletes the counters of
// its tenant, and a TRUNCATE TABLE deletes no counter.
func (t *Tx) dropFloors(deletes []logentry.TableDeleteRange) {
	for _, u := range t.counterOrder {
		if u.floor == 0 {
			continue
		}
		for _, d := range deletes {
			if bytes.Compare(d.Lower, u.mark.Key) <= 0 && (d.Upper == nil || bytes.Compare(u.mark.Key, d.Upper) < 0) {
				u.floor = 0
				break
			}
		}
	}
}

// counterRaises returns the raise of each counter that t raises at its
// commit, in the order of the first uses of the counters.
func (t *Tx) counterRaises() []commitrequest.CounterRaise {
	var raises []commitrequest.CounterRaise
	for _, u := range t.counterOrder {
		if u.floor > 0 {
			raises = append(raises, commitrequest.CounterRaise{Key: u.mark.Key, Limit: u.limit, Floor: u.floor})
		}
	}
	return raises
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
	key, err := tablekey.RowIdCounterKey(tableID, ten)
	if err != nil {
		return 0, err
	}
	m := RowIDCounterMark(key)
	u, err := t.counter(m)
	if err != nil {
		return 0, err
	}
	u.internal = true
	n, err := t.lead.TakeNumber(t.acct.Request().Context(), m, math.MaxUint64, 0, t.snapshot.LSN())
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
// their first uses, without the counters for which the commit writes
// nothing.
func (t *Tx) counterMarks() []commitrequest.Mark {
	marks := make([]commitrequest.Mark, 0, len(t.counterOrder))
	for _, u := range t.counterOrder {
		if !u.idle() {
			marks = append(marks, u.mark)
		}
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
