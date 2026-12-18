package exec

import (
	"errors"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// ReadView is the part of Txn that reads: the keys, the events, and the
// catalog of the snapshot, the tenant, and the time. Each method does what
// the method of Txn with its name does.
//
// A Txn of a query, which only reads, is a ReadView that embeds ReadOnly
// for the other methods of Txn.
type ReadView interface {
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	Lookup(key []byte) (value []byte, found bool, err error)
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	RecordReadRange(src catalog.ReadSource, lower, upper []byte) error
	RecordReadKey(src catalog.ReadSource, key []byte) error
	RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error
	RemainingReadRecord() int64
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
	Cursor() (txn.ReadCursor, error)
	Catalog() catalog.Reader
	Tenant() tenant.Key
	Time() time.Time
}

// ReadView and ReadOnly split the methods of Txn: each method of Txn is a
// method of one of them, and none is a method of both.
var _ Txn = struct {
	ReadView
	*ReadOnly
}{}

// ReadOnly is the rest of the Txn of a query, besides its ReadView. A query
// only reads, and Check refuses the statements that write for Query, so the
// executor calls no method that writes in a query. Each method that writes
// writes nothing and keeps an error, which WriteErr returns after the run.
// The methods that record a use for the commit record nothing, because a
// query does not commit. The zero ReadOnly is ready to use.
type ReadOnly struct {
	mu  sync.Mutex
	err error
}

// WriteErr returns the error of a write of the executor in the query, or
// nil.
func (r *ReadOnly) WriteErr() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// wrote keeps the error of a write of the executor in the query.
func (r *ReadOnly) wrote() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err == nil {
		r.err = errors.New("the executor wrote in a query, and a query only reads")
	}
}

// refuse keeps the error of a write, as wrote does, and returns it.
func (r *ReadOnly) refuse() error {
	r.wrote()
	return r.WriteErr()
}

// Put does not write, and keeps the error of the write.
func (r *ReadOnly) Put([]byte, []byte) { r.wrote() }

// PutOnCommit does not write, as Put does not.
func (r *ReadOnly) PutOnCommit([]byte, []byte, func(time.Time) ([]byte, error)) { r.wrote() }

// Delete does not write, as Put does not.
func (r *ReadOnly) Delete([]byte) { r.wrote() }

// PutRow does not write, as Put does not.
func (r *ReadOnly) PutRow([]byte, []byte, txn.Rows) { r.wrote() }

// DeleteRow does not write, as Put does not.
func (r *ReadOnly) DeleteRow([]byte, txn.Rows) { r.wrote() }

// DeleteRange does not write, as Put does not.
func (r *ReadOnly) DeleteRange([]byte, []byte) error { return r.refuse() }

// DeleteRanges does not write, as Put does not.
func (r *ReadOnly) DeleteRanges(txn.Ranges) error { return r.refuse() }

// Wrote reports false, because a query writes no key.
func (r *ReadOnly) Wrote([]byte) bool { return false }

// Require adds no condition, because a query does not commit.
func (r *ReadOnly) Require(txn.Precondition) { r.wrote() }

// Truncated records nothing, because a query truncates no table.
func (r *ReadOnly) Truncated(*catalog.Table, tenant.Key) { r.wrote() }

// HasTruncated reports false, because a query truncates no table.
func (r *ReadOnly) HasTruncated(catalog.ObjectID, tenant.Key) bool { return false }

// CatalogBytes gives no size, because a query writes no definition.
func (r *ReadOnly) CatalogBytes() (int64, error) { return 0, r.refuse() }

// TenantTypes gives no number, because a query writes no definition.
func (r *ReadOnly) TenantTypes() (int, error) { return 0, r.refuse() }

// NewObjectID gives no ID, because a query creates no object.
func (r *ReadOnly) NewObjectID() (catalog.ObjectID, error) { return 0, r.refuse() }

// TakeNumber gives no number, because a query writes no row.
func (r *ReadOnly) TakeNumber(commitrequest.Mark, uint64) (uint64, error) { return 0, r.refuse() }

// RaiseCounter raises no counter, because a query writes no row.
func (r *ReadOnly) RaiseCounter(commitrequest.Mark, uint64, uint64) error { return r.refuse() }

// RaiseOnCommit raises no counter, because a query does not commit.
func (r *ReadOnly) RaiseOnCommit(commitrequest.Mark, uint64, uint64) error { return r.refuse() }

// Inserted records nothing, because a query adds no row.
func (r *ReadOnly) Inserted(*catalog.Table, []types.Value) { r.wrote() }

// LastInserted returns no row, because a query adds none.
func (r *ReadOnly) LastInserted(catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	return nil, nil, false
}

// UseTable records nothing, because a query does not commit.
func (r *ReadOnly) UseTable(catalog.ObjectID, string, string) {}

// UseType records nothing, because a query does not commit.
func (r *ReadOnly) UseType(catalog.ObjectID, string, string) {}

// UseLink records nothing, because a query does not commit.
func (r *ReadOnly) UseLink(catalog.ObjectID, catalog.LinkID, string, string) {}

// DeferDDLCheck records nothing, because a query does not run DDL.
func (r *ReadOnly) DeferDDLCheck(func(catalog.Reader) error) {}

// UseColumns records nothing, because a query does not commit.
func (r *ReadOnly) UseColumns(*catalog.Table, string, string, txn.ColumnUse) {}

// UseEventColumns records nothing, as UseColumns.
func (r *ReadOnly) UseEventColumns(catalog.ObjectID, *catalog.EventSchema, string, string, txn.ColumnUse) {
}

// UseStream records nothing, because a query does not commit.
func (r *ReadOnly) UseStream(catalog.ObjectID, string, string) {}

// UseQueue records nothing, as UseStream.
func (r *ReadOnly) UseQueue(catalog.ObjectID, string, string) {}

// UseSchedule records nothing, as UseStream.
func (r *ReadOnly) UseSchedule(catalog.ObjectID, string, string) {}

// Emit emits no event, because a query writes nothing.
func (r *ReadOnly) Emit(catalog.ObjectID, catalog.ObjectKind, string, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	return txn.Emitted{}, r.refuse()
}

// Trigger adds no tick, because a query writes nothing.
func (r *ReadOnly) Trigger(catalog.ObjectID, string, logentry.StreamEvent, bool, int) (txn.Emitted, error) {
	return txn.Emitted{}, r.refuse()
}

// EmitAsync adds no event, because a query writes nothing.
func (r *ReadOnly) EmitAsync(catalog.ObjectID, catalog.ObjectKind, string, string, string, keyspace.Tenant, logentry.StreamEvent) (txn.Emitted, error) {
	return txn.Emitted{}, r.refuse()
}

// Emits returns 0, because a query emits no event.
func (r *ReadOnly) Emits() int { return 0 }

// NameReceipt names no receipt, because a query writes nothing.
func (r *ReadOnly) NameReceipt(streamkey.Receipt) error { return r.refuse() }

// Cancel cancels no event, because a query writes nothing.
func (r *ReadOnly) Cancel(streamkey.Receipt) error { return r.refuse() }

// CancelNamed cancels no event, because a query writes nothing.
func (r *ReadOnly) CancelNamed(catalog.ObjectID, catalog.ObjectKind, string, keyspace.Tenant, string) (bool, error) {
	return false, r.refuse()
}

// Settle settles no delivery, because a query writes nothing.
func (r *ReadOnly) Settle(commitrequest.ConsumerSettle) error { return r.refuse() }

// TakeDeadLetters takes no event of a DLQ, because a query writes nothing.
func (r *ReadOnly) TakeDeadLetters(txn.DeadLetterOwner, bool) (*txn.DeadLetterTake, error) {
	return nil, r.refuse()
}

// InsertDeadLetter puts no event in a DLQ, because a query writes nothing.
func (r *ReadOnly) InsertDeadLetter(txn.DeadLetterOwner, commitrequest.ConsumerInsertDLQ) (int, error) {
	return 0, r.refuse()
}

// Seek moves no Consumer, because a query writes nothing.
func (r *ReadOnly) Seek(commitrequest.ConsumerSeek, string) error { return r.refuse() }

// TruncateStream deletes no event, because a query writes nothing.
func (r *ReadOnly) TruncateStream(catalog.ObjectID, string, tenant.Key) { r.wrote() }

// TruncateQueue deletes no event, because a query writes nothing.
func (r *ReadOnly) TruncateQueue(catalog.ObjectID, string, tenant.Key) { r.wrote() }

// CheckDrained checks nothing, because a query purges nothing.
func (r *ReadOnly) CheckDrained(tenant.Key) error { return r.refuse() }

// PurgeStreams deletes no event, because a query writes nothing.
func (r *ReadOnly) PurgeStreams(tenant.Key, bool) { r.wrote() }

// FenceTenant and UnfenceTenant do not write, and keep the error of the
// write.
func (r *ReadOnly) FenceTenant(commitrequest.FenceStep, [16]byte) error { return r.refuse() }
func (r *ReadOnly) UnfenceTenant(commitrequest.UnfenceStep) error       { return r.refuse() }
