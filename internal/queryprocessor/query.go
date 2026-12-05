package queryprocessor

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Query runs the query sql with the values params of its parameters, and
// with the tenant ID tn, or with none for the zero ID, on the last committed
// state. It passes the columns of the result to out, and then
// each row, as it reads them. A query runs at the same time as the
// batches, and never conflicts.
//
// A query is not a transaction: it keeps no record of its reads, so the
// size of what it reads has no limit. While out makes the query wait, as a
// client that does not read does, the query reads no more. When the query
// holds its snapshot more than snapshotHoldMax of leader time, it fails with
// SNAPSHOT_EXPIRED. The rows that it passed to out before an error are the
// first rows of the result.
func (p *Processor) Query(ctx context.Context, tn tenant.ID, sql string, params []types.Value, out exec.Rows) error {
	parsed, err := parse(sql, len(params), statements.RpcQuery, tn)
	if err != nil {
		return err
	}
	req := newRequest(ctx, tn)
	if p.multiShard {
		if id, ok := tn.Get(); ok {
			target, err := p.router.ShardForTenant(id)
			if err != nil {
				return err
			}
			if sp, ok := target.(ShardProcessor); ok && sp.Processor() != p {
				return sp.Processor().queryLocal(ctx, req, parsed, params, target.ID(), out)
			}
			if err := p.begin(kindQuery); err != nil {
				return err
			}
			defer p.end(kindQuery)
			return p.querySingleTenant(ctx, req, parsed, params, tn, out)
		}
		if err := p.begin(kindQuery); err != nil {
			return err
		}
		defer p.end(kindQuery)
		return p.queryMulti(ctx, req, parsed, params, out)
	}
	if err := p.begin(kindQuery); err != nil {
		return err
	}
	defer p.end(kindQuery)
	if err := p.catchUpCatalog(ctx, shardmap.GlobalID); err != nil {
		return err
	}
	return p.query(ctx, req, parsed, params, out)
}

func (p *Processor) queryLocal(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, targetShard string, out exec.Rows) error {
	if err := p.begin(kindQuery); err != nil {
		return err
	}
	defer p.end(kindQuery)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return err
	}
	return p.query(ctx, req, parsed, params, out)
}

// query runs the parsed query of the request req with the values params of
// its parameters on the state at the LSN that the Journal committed, and
// passes its result to out.
func (r *reader) query(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, out exec.Rows) error {
	s, err := r.snapshot(ctx, r.journal.CommittedLSN(), false)
	if err != nil {
		return err
	}
	q := &queryRead{snapshot: s, view: s.View}
	q.acct = req.Transaction(func() error { return r.snapshots.check(s.entry, holderQuery) })
	r.snapshots.watch(s.entry, holderQuery, q.expire)
	p, err := prepare(q, parsed, params, true)
	if err == nil {
		err = exec.Stream(q, q.acct.Statement(), p, params, r.lead, out)
	}
	if werr := q.wrote(); err == nil {
		err = werr
	}
	if cerr := q.close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}

// The size of the chunks in which a query scans its view: the number of the
// keys, and the bytes of the keys and the values. A chunk holds at least one
// key.
const (
	queryChunkKeys  = 1024
	queryChunkBytes = 256 << 10
)

// errChunkFull stops the scan of one chunk.
var errChunkFull = errors.New("the chunk of the scan is full")

// queryRead is the exec.Txn of a query. It reads the view of the query at
// its snapshot, and records no read.
//
// It scans in chunks: it copies the keys and the values of a chunk, and
// passes them on after it has left the view. So no read of the view is open
// while the query waits for its client, and the reader can close the view
// of a query that passed its limit meanwhile.
type queryRead struct {
	// snapshot is the snapshot of the query. Its view is in view while it
	// is open.
	snapshot *snapshot
	// acct is the account of the read of the query. Only the goroutine of
	// the query uses it.
	acct *account.Transaction

	// mu guards the fields below. A read holds it while it reads the view.
	mu sync.Mutex
	// view is nil after the view closed.
	view View
	// err is the error of each read after the view closed:
	// SNAPSHOT_EXPIRED, or errQueryEnded.
	err error
	// closeErr is the error of the close of the view, and of the cursors
	// that were open then.
	closeErr error
	// cursors holds the cursors of the query that are open. The close of
	// the view closes them first.
	cursors []*queryCursor
	// write is the error of a write of the executor, which a query does
	// not make.
	write error
}

var _ exec.Txn = (*queryRead)(nil)

// read calls fn with the view, after its account checked that the query
// was not canceled, and has not held its snapshot past the limit. When the
// check fails, read closes the view, and fails with the error of the check,
// such as SNAPSHOT_EXPIRED.
func (q *queryRead) read(fn func(v View) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.view == nil {
		return q.err
	}
	if err := q.acct.Check(); err != nil {
		q.closeView(err)
		return err
	}
	return fn(q.view)
}

// Get returns the value at key: a query records no read, so it has no use
// for the source of the read.
func (q *queryRead) Get(_ txn.Source, key []byte) ([]byte, bool, error) { return q.get(key) }

// get returns the value at key.
func (q *queryRead) get(key []byte) (value []byte, found bool, err error) {
	err = q.read(func(v View) error {
		value, found, err = v.Get(key)
		return err
	})
	return value, found, err
}

// Catalog returns the decoded catalog of the catalog version of the snapshot
// of the query. It reads an object that no statement of that version used
// yet with Get.
func (q *queryRead) Catalog() catalog.Reader { return q.snapshot.catalog.Reader(q.get) }

// SnapshotCatalog returns the catalog of the snapshot of the query, as
// Catalog does: a query writes no key of the catalog.
func (q *queryRead) SnapshotCatalog() catalog.Reader { return q.Catalog() }

// LookupRange calls fn with each key from lower up to upper and its value,
// as Scan does: a query records no read.
func (q *queryRead) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return q.Scan(nil, lower, upper, fn)
}

// Scan calls fn with each key from lower up to upper and its value. It reads
// the keys in chunks, and calls fn for the keys of a chunk after it has
// read the chunk. A query records no read, so it has no use for the source
// of the read.
func (q *queryRead) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return q.chunks(lower, upper, fn, func(v View) scanner { return v })
}

// scanner scans the keys of a range.
type scanner interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// chunks calls fn with each key from lower up to upper and its value, as
// Scan does, and reads each chunk through the scanner that by gives for
// the view.
func (q *queryRead) chunks(lower, upper []byte, fn func(key, value []byte) error, by func(v View) scanner) error {
	for {
		var (
			// buf holds the keys and the values of the chunk, and ends
			// holds where each key and each value ends in buf.
			buf  []byte
			ends []int
			next []byte
		)
		err := q.read(func(v View) error {
			err := by(v).Scan(lower, upper, func(key, value []byte) error {
				if len(ends) > 0 && (len(ends) == 2*queryChunkKeys || len(buf) >= queryChunkBytes) {
					next = append([]byte(nil), key...)
					return errChunkFull
				}
				buf = append(buf, key...)
				ends = append(ends, len(buf))
				buf = append(buf, value...)
				ends = append(ends, len(buf))
				return nil
			})
			if errors.Is(err, errChunkFull) {
				return nil
			}
			return err
		})
		if err != nil {
			return err
		}
		start := 0
		for i := 0; i < len(ends); i += 2 {
			key, value := buf[start:ends[i]:ends[i]], buf[ends[i]:ends[i+1]:ends[i+1]]
			start = ends[i+1]
			if err := fn(key, value); err != nil {
				return err
			}
		}
		if next == nil {
			return nil
		}
		lower = next
	}
}

// Cursor returns a cursor that reads its ranges in chunks, as Scan does,
// through one cursor of the view. The close of the view closes it, so a
// read after that fails as Scan does.
func (q *queryRead) Cursor() (txn.ReadCursor, error) {
	var c *queryCursor
	err := q.read(func(v View) error {
		vc, err := v.Cursor()
		if err != nil {
			return err
		}
		c = &queryCursor{q: q, c: vc}
		q.cursors = append(q.cursors, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c, nil
}

// queryCursor is a cursor of a query.
type queryCursor struct {
	q *queryRead
	// c is the cursor of the view, or nil after it closed. The mutex of q
	// guards it.
	c txn.Cursor
}

// Scan calls fn with each key from lower up to upper and its value, as
// queryRead.Scan does.
func (c *queryCursor) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return c.q.chunks(lower, upper, fn, func(View) scanner { return c.c })
}

// Close closes the cursor of the view, unless the close of the view closed
// it, and returns the error of its close.
func (c *queryCursor) Close() error {
	q := c.q
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.c == nil {
		return nil
	}
	err := c.c.Close()
	c.c = nil
	q.cursors = slices.DeleteFunc(q.cursors, func(o *queryCursor) bool { return o == c })
	return err
}

// Put does not write, because a query only reads. Check refuses the
// statements that write for Query, so the executor calls no method that
// writes in a query.
func (q *queryRead) Put([]byte, []byte) { q.wroteOnce() }

// Delete does not write, as Put does not.
func (q *queryRead) Delete([]byte) { q.wroteOnce() }

// PutRow does not write, as Put does not.
func (q *queryRead) PutRow([]byte, []byte, txn.Rows) { q.wroteOnce() }

// DeleteRow does not write, as Put does not.
func (q *queryRead) DeleteRow([]byte, txn.Rows) { q.wroteOnce() }

// DeleteRange does not write, as Put does not.
func (q *queryRead) DeleteRange([]byte, []byte) { q.wroteOnce() }

// DeleteRanges does not write, as Put does not.
func (q *queryRead) DeleteRanges(txn.Ranges) error {
	q.wroteOnce()
	return q.wrote()
}

// Lookup returns the value at key, as Get does: a query records no read.
func (q *queryRead) Lookup(key []byte) ([]byte, bool, error) { return q.get(key) }

// CatalogBytes gives no size, because a query writes no definition.
func (q *queryRead) CatalogBytes() (int64, error) {
	q.wroteOnce()
	return 0, q.wrote()
}

// Wrote reports false, because a query writes no key.
func (q *queryRead) Wrote([]byte) bool { return false }

// NewObjectID gives no ID, because a query creates no object.
func (q *queryRead) NewObjectID() (catalog.ObjectID, error) {
	q.wroteOnce()
	return 0, q.wrote()
}

// TakeNumber gives no number, because a query writes no row.
func (q *queryRead) TakeNumber(commitrequest.Mark, uint64) (uint64, error) {
	q.wroteOnce()
	return 0, q.wrote()
}

// RaiseCounter raises no counter, because a query writes no row.
func (q *queryRead) RaiseCounter(commitrequest.Mark, uint64, uint64) error {
	q.wroteOnce()
	return q.wrote()
}

// Inserted records nothing, because a query adds no row.
func (q *queryRead) Inserted(*catalog.Table, []types.Value) { q.wroteOnce() }

// LastInserted returns no row, because a query adds none.
func (q *queryRead) LastInserted(catalog.ObjectID) (*catalog.Table, []types.Value, bool) {
	return nil, nil, false
}

// Require adds no condition, because a query does not commit.
func (q *queryRead) Require(txn.Precondition) { q.wroteOnce() }

// Truncated records nothing, because a query truncates no table.
func (q *queryRead) Truncated(catalog.ObjectID, tenant.ID) { q.wroteOnce() }

// HasTruncated reports false, because a query truncates no table.
func (q *queryRead) HasTruncated(catalog.ObjectID, tenant.ID) bool { return false }

// Tenant returns the tenant ID of the request of the query.
func (q *queryRead) Tenant() tenant.ID { return q.acct.Request().Tenant() }

// Time returns the leader time at which the leader took the snapshot of the
// query.
func (q *queryRead) Time() time.Time { return q.snapshot.entry.Taken }

// UseTable records nothing, because a query does not commit.
func (q *queryRead) UseTable(catalog.ObjectID, string, string) {}

// wroteOnce keeps the error of a write of the executor in the query.
func (q *queryRead) wroteOnce() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.write == nil {
		q.write = errors.New("the executor wrote in a query, and a query only reads")
	}
}

// wrote returns the error of a write of the executor in the query, or nil.
func (q *queryRead) wrote() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.write
}

// expire closes the view of the query, which held its snapshot past the
// limit, so that each later read fails with err. A commit calls it. When
// the query reads now, expire does nothing: the read checks the limit
// itself the next time.
func (q *queryRead) expire(err error) {
	if !q.mu.TryLock() {
		return
	}
	defer q.mu.Unlock()
	if q.view != nil {
		q.closeView(err)
	}
}

// close closes the view of the query, unless it closed before, and returns
// the error of the close.
func (q *queryRead) close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.view != nil {
		q.closeView(errQueryEnded)
	}
	return q.closeErr
}

// errQueryEnded is the error of a read after the end of its query.
var errQueryEnded = errors.New("the query read its view after its end")

// closeView closes the snapshot: it removes it from the registry, releases
// its catalog, and closes its view. Each later read fails with err. The
// caller holds mu.
func (q *queryRead) closeView(err error) {
	var errs []error
	for _, c := range q.cursors {
		errs = append(errs, c.c.Close())
		c.c = nil
	}
	q.cursors = nil
	q.closeErr = errors.Join(append(errs, q.snapshot.Close())...)
	q.view, q.err = nil, err
}
