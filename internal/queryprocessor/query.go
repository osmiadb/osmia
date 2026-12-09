package queryprocessor

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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
	_, err := p.QueryPage(ctx, tn, sql, params, 0, "", out)
	return err
}

// QueryPage runs the query sql with optional pagination (pageSize > 0 and
// pageToken), streaming columns and rows to out and returning any
// next_page_token and prev_page_token.
func (p *Processor) QueryPage(ctx context.Context, tn tenant.ID, sql string, params []types.Value, pageSize uint32, pageToken string, out exec.Rows) (exec.PageTokens, error) {
	parsed, err := parse(sql, len(params), statements.RpcQuery, tn)
	if err != nil {
		return exec.PageTokens{}, err
	}
	page, err := buildPageRequest(sql, parsed, params, tn, pageSize, pageToken)
	if err != nil {
		return exec.PageTokens{}, err
	}
	req := newRequest(ctx, tn)
	if p.multiShard {
		if id, ok := tn.Get(); ok {
			target, err := p.router.ShardForTenant(id)
			if err != nil {
				return exec.PageTokens{}, err
			}
			if sp, ok := target.(ShardProcessor); ok && sp.Processor() != p {
				return sp.Processor().queryLocalPage(ctx, req, parsed, params, page, target.ID(), out)
			}
			if err := p.begin(kindQuery); err != nil {
				return exec.PageTokens{}, err
			}
			defer p.end(kindQuery)
			return p.querySingleTenantPage(ctx, req, parsed, params, tn, page, out)
		}
		if err := p.begin(kindQuery); err != nil {
			return exec.PageTokens{}, err
		}
		defer p.end(kindQuery)
		return p.queryMultiPage(ctx, req, parsed, params, page, out)
	}
	if err := p.begin(kindQuery); err != nil {
		return exec.PageTokens{}, err
	}
	defer p.end(kindQuery)
	if err := p.catchUpCatalog(ctx, shardmap.GlobalID); err != nil {
		return exec.PageTokens{}, err
	}
	return p.queryPage(ctx, req, parsed, params, page, out)
}

func (p *Processor) queryLocalPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, page exec.PageRequest, targetShard string, out exec.Rows) (exec.PageTokens, error) {
	if err := p.begin(kindQuery); err != nil {
		return exec.PageTokens{}, err
	}
	defer p.end(kindQuery)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return exec.PageTokens{}, err
	}
	s, err := p.snapshot(ctx, p.journal.CommittedLSN(), false)
	if err != nil {
		return exec.PageTokens{}, err
	}
	var shared *snapshot
	if p.isTenantShard() {
		s, shared, err = p.alignSharedSnapshot(ctx, s, 0, func(sn *snapshot) (bool, error) {
			return stmtReferencesShared(parsed.Statement, sn)
		})
		if err != nil {
			return exec.PageTokens{}, err
		}
	}
	return p.queryPageOn(s, shared, req, parsed, params, page, out)
}

// query runs the parsed query without pagination, delegating to queryPage.
func (r *reader) query(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, out exec.Rows) error {
	_, err := r.queryPage(ctx, req, parsed, params, exec.PageRequest{}, out)
	return err
}

// queryPage runs the parsed query of the request req with the values params of
// its parameters and optional pagination on the state at the LSN that the
// Journal committed, passing its result to out.
func (r *reader) queryPage(ctx context.Context, req *account.Request, parsed *syntax.Parsed, params []types.Value, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	s, err := r.snapshot(ctx, r.journal.CommittedLSN(), false)
	if err != nil {
		return exec.PageTokens{}, err
	}
	return r.queryPageOn(s, nil, req, parsed, params, page, out)
}

func (r *reader) queryPageOn(s, shared *snapshot, req *account.Request, parsed *syntax.Parsed, params []types.Value, page exec.PageRequest, out exec.Rows) (exec.PageTokens, error) {
	q := &queryRead{snapshot: s, sharedSnapshot: shared, view: s.View}
	if shared != nil {
		q.sharedView = shared.View
	}
	check := func() error { return r.snapshots.check(s.entry, holderQuery) }
	if shared != nil {
		check = func() error {
			if err := r.snapshots.check(s.entry, holderQuery); err != nil {
				return err
			}
			return shared.snapshots.check(shared.entry, holderQuery)
		}
	}
	q.acct = req.Transaction(check)
	r.snapshots.watch(s.entry, holderQuery, q.expire)
	if shared != nil {
		shared.snapshots.watch(shared.entry, holderQuery, q.expire)
	}
	p, err := preparePage(q, parsed, params, true, page.Size > 0)
	var tokens exec.PageTokens
	if err == nil {
		var st *account.Statement
		if st, err = r.statement(q.acct); err == nil {
			tokens, err = exec.StreamPage(q, st, p, params, r.lead, page, out)
		}
	}
	if werr := q.wrote(); err == nil {
		err = werr
	}
	if cerr := q.close(); cerr != nil {
		return exec.PageTokens{}, errors.Join(err, cerr)
	}
	return tokens, err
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
	// is open. sharedSnapshot is the optional pinned Shard 0 snapshot for
	// reading SHARED tables in a tenanted Query.
	snapshot       *snapshot
	sharedSnapshot *snapshot
	// acct is the account of the read of the query. Only the goroutine of
	// the query uses it.
	acct *account.Transaction
	// sharedTables caches whether a table ID in snapshot.catalog is SHARED.
	// Only the goroutine of the query uses it.
	sharedTables map[catalog.ObjectID]bool

	// mu guards the fields below. A read holds it while it reads the view.
	mu sync.Mutex
	// view and sharedView are nil after the views closed.
	view       View
	sharedView View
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

// isSharedKey reports whether key targets table data of a SHARED table when
// q holds a pinned Shard 0 snapshot. Called outside q.mu.
func (q *queryRead) isSharedKey(key []byte) (bool, error) {
	if q.sharedSnapshot == nil {
		return false, nil
	}
	kind, id, ok := keyspace.GroupID(key)
	if !ok || id == 0 {
		return false, nil
	}
	if kind != keys.TableRow && kind != keys.IndexEntry && kind != keys.UniqueEntry && kind != keys.RowIdMap {
		return false, nil
	}
	tid := catalog.ObjectID(id)
	if shared, cached := q.sharedTables[tid]; cached {
		return shared, nil
	}
	d, found, err := q.Catalog().Descriptor(tid)
	if err != nil {
		return false, err
	}
	shared := false
	if found {
		if def, isTable := d.(*catalog.Table); isTable && def.Shared {
			shared = true
		}
	}
	if q.sharedTables == nil {
		q.sharedTables = map[catalog.ObjectID]bool{}
	}
	q.sharedTables[tid] = shared
	return shared, nil
}

// read calls fn with the Data Shard view, after its account checked that the
// query was not canceled, and has not held its snapshot past the limit.
func (q *queryRead) read(fn func(v View) error) error {
	return q.readView(false, fn)
}

func (q *queryRead) readView(shared bool, fn func(v View) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.view == nil {
		return q.err
	}
	if err := q.acct.Check(); err != nil {
		q.closeView(err)
		return err
	}
	if shared {
		return fn(q.sharedView)
	}
	return fn(q.view)
}

// Get returns the value at key: a query records no read, so it has no use
// for the source of the read.
func (q *queryRead) Get(_ txn.Source, key []byte) ([]byte, bool, error) { return q.get(key) }

// get returns the value at key.
func (q *queryRead) get(key []byte) (value []byte, found bool, err error) {
	shared, err := q.isSharedKey(key)
	if err != nil {
		return nil, false, err
	}
	err = q.readView(shared, func(v View) error {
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

// LookupRangeReverse calls fn with each key from lower up to upper and its
// value, in reverse key order, as ScanReverse does: a query records no read.
func (q *queryRead) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return q.ScanReverse(nil, lower, upper, fn)
}

// RecordReadRange is a no-op because a query records no read.
func (q *queryRead) RecordReadRange(txn.Source, []byte, []byte) error { return nil }

// RecordReadKey is a no-op because a query records no read.
func (q *queryRead) RecordReadKey(txn.Source, []byte) error { return nil }

// Scan calls fn with each key from lower up to upper and its value. It reads
// the keys in chunks, and calls fn for the keys of a chunk after it has
// read the chunk. A query records no read, so it has no use for the source
// of the read.
func (q *queryRead) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return q.chunks(shared, lower, upper, fn, func(v View) (scanner, error) { return v, nil })
}

// ScanReverse calls fn with each key from lower up to upper and its value, in
// reverse key order, chunked by queryChunkKeys and queryChunkBytes.
func (q *queryRead) ScanReverse(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return q.chunksReverse(shared, lower, upper, fn, func(v View) (reverseScanner, error) { return v, nil })
}

// scanner scans the keys of a range.
type scanner interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// reverseScanner scans the keys of a range in reverse key order.
type reverseScanner interface {
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}

// chunks calls fn with each key from lower up to upper and its value, as
// Scan does, and reads each chunk through the scanner that by gives for
// the view.
func (q *queryRead) chunks(shared bool, lower, upper []byte, fn func(key, value []byte) error, by func(v View) (scanner, error)) error {
	for {
		var (
			// buf holds the keys and the values of the chunk, and ends
			// holds where each key and each value ends in buf.
			buf  []byte
			ends []int
			next []byte
		)
		err := q.readView(shared, func(v View) error {
			sc, err := by(v)
			if err != nil {
				return err
			}
			err = sc.Scan(lower, upper, func(key, value []byte) error {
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

// chunksReverse calls fn with each key from lower up to upper and its value,
// in reverse key order, updating upper = lastKey between chunks.
func (q *queryRead) chunksReverse(shared bool, lower, upper []byte, fn func(key, value []byte) error, by func(v View) (reverseScanner, error)) error {
	for {
		var (
			buf  []byte
			ends []int
			more bool
		)
		err := q.readView(shared, func(v View) error {
			sc, err := by(v)
			if err != nil {
				return err
			}
			err = sc.ScanReverse(lower, upper, func(key, value []byte) error {
				if len(ends) > 0 && (len(ends) == 2*queryChunkKeys || len(buf) >= queryChunkBytes) {
					more = true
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
		var lastKey []byte
		start := 0
		for i := 0; i < len(ends); i += 2 {
			key, value := buf[start:ends[i]:ends[i]], buf[ends[i]:ends[i+1]:ends[i+1]]
			start = ends[i+1]
			lastKey = key
			if err := fn(key, value); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		upper = lastKey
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
	// c and sharedC are the cursors of the views, or nil after they closed.
	// The mutex of q guards them.
	c       txn.Cursor
	sharedC txn.Cursor
}

func (c *queryCursor) cursorFor(shared bool, v View) (txn.Cursor, error) {
	if !shared {
		return c.c, nil
	}
	if c.sharedC == nil {
		sc, err := v.Cursor()
		if err != nil {
			return nil, err
		}
		c.sharedC = sc
	}
	return c.sharedC, nil
}

// Scan calls fn with each key from lower up to upper and its value, as
// queryRead.Scan does.
func (c *queryCursor) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := c.q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return c.q.chunks(shared, lower, upper, fn, func(v View) (scanner, error) { return c.cursorFor(shared, v) })
}

// ScanReverse calls fn with each key from lower up to upper and its value, in
// reverse key order, as queryRead.ScanReverse does.
func (c *queryCursor) ScanReverse(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := c.q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return c.q.chunksReverse(shared, lower, upper, fn, func(v View) (reverseScanner, error) { return c.cursorFor(shared, v) })
}

// Close closes the cursor of the view, unless the close of the view closed
// it, and returns the error of its close.
func (c *queryCursor) Close() error {
	q := c.q
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.c == nil && c.sharedC == nil {
		return nil
	}
	var err error
	if c.c != nil {
		err = c.c.Close()
		c.c = nil
	}
	if c.sharedC != nil {
		err = errors.Join(err, c.sharedC.Close())
		c.sharedC = nil
	}
	q.cursors = slices.DeleteFunc(q.cursors, func(o *queryCursor) bool { return o == c })
	return err
}

// ScanColumnar calls fn with the rows of the Append-Only table def in the
// range of o, as the transaction reads them, in the batches of the
// snapshot: it reads a batch under the lock of the view, and calls fn after
// it has left the view. The scan of the Columnar Store waits between two
// batches, and goes on only while the view is open: a scan that finds the
// view closed stops, and reads no other row.
func (q *queryRead) ScanColumnar(def *catalog.Table, o txn.ColumnarScan, fn func(txn.ColumnarBatch) error) error {
	read := func(f func(txn.ColumnarSnapshot) error) error {
		return q.read(func(v View) error { return f(v) })
	}
	return scanColumnarChunks(read, def, o, fn)
}

// scanColumnarChunks calls fn with the batches of the rows of the
// Append-Only table def in the range of o that the snapshot of read gives.
// read calls its function with the snapshot while the snapshot is open,
// under the lock that keeps it open, or fails with the error of a closed
// snapshot. The scan of the snapshot runs as a pull iterator, so it reads
// one batch inside each read, and holds no lock while fn runs: a receiver
// that stops after a batch leaves the rest of the snapshot unread. Select
// of o runs inside read.
func scanColumnarChunks(read func(func(txn.ColumnarSnapshot) error) error, def *catalog.Table, o txn.ColumnarScan, fn func(txn.ColumnarBatch) error) error {
	one, oneTenant := o.Tenant.Get()
	if !def.HasTenant() {
		one, oneTenant = "", false
	}
	r := txn.ColumnarRead{Table: uint64(def.ID), Tenant: one, OneTenant: oneTenant, TimeMin: o.TimeMin, TimeMax: o.TimeMax, Reverse: o.Reverse, After: o.After, AfterTime: o.AfterTime, AfterSeq: o.AfterSeq, Columns: o.Columns, Equal: o.Equal, Filter: o.Filter, Select: o.Select}
	var snap txn.ColumnarSnapshot
	var scanErr error
	next, stop := iter.Pull(func(yield func(txn.ColumnarBatch) bool) {
		scanErr = snap.ScanColumnar(r, func(b txn.ColumnarBatch) error {
			if !yield(b) {
				return errChunkFull
			}
			return nil
		})
	})
	defer stop()
	for {
		var b txn.ColumnarBatch
		done := false
		err := read(func(s txn.ColumnarSnapshot) error {
			snap = s
			var ok bool
			if b, ok = next(); !ok {
				done = true
				return scanErr
			}
			return nil
		})
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if err := fn(b); err != nil {
			return err
		}
	}
}

// Append does not write, as Put does not.
func (q *queryRead) Append(*catalog.Table, []txn.Appended) error {
	q.wroteOnce()
	return q.wrote()
}

// TruncateColumnar does not write, as Put does not.
func (q *queryRead) TruncateColumnar(*catalog.Table, tenant.ID) error {
	q.wroteOnce()
	return q.wrote()
}

// PurgeColumnar does not write, as Put does not.
func (q *queryRead) PurgeColumnar(tenant.ID) error {
	q.wroteOnce()
	return q.wrote()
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
func (q *queryRead) Truncated(*catalog.Table, tenant.ID) { q.wroteOnce() }

// HasTruncated reports false, because a query truncates no table.
func (q *queryRead) HasTruncated(catalog.ObjectID, tenant.ID) bool { return false }

// Tenant returns the tenant ID of the request of the query.
func (q *queryRead) Tenant() tenant.ID { return q.acct.Request().Tenant() }

// Time returns the leader time at which the leader took the snapshot of the
// query.
func (q *queryRead) Time() time.Time { return q.snapshot.entry.Taken }

// UseTable records nothing, because a query does not commit.
func (q *queryRead) UseTable(catalog.ObjectID, string, string) {}

// UseType records nothing, because a query does not commit.
func (q *queryRead) UseType(catalog.ObjectID, string, string) {}

// UseLink records nothing, because a query does not commit.
func (q *queryRead) UseLink(catalog.ObjectID, catalog.LinkID, string, string) {}

// DeferDDLCheck records nothing, because a query does not run DDL.
func (q *queryRead) DeferDDLCheck(func(catalog.Reader) error) {}

// UseColumns records nothing: a query does not commit.
func (q *queryRead) UseColumns(*catalog.Table, string, string, txn.ColumnUse) {
}

// UseStream records nothing, because a query does not commit.
func (q *queryRead) UseStream(catalog.ObjectID, string, string) {}

// StreamEvent returns the bytes of the event at the position pos of the
// Stream of key, a key of an index of the Stream, at the snapshot of the
// query.
func (q *queryRead) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	id, _, _, err := keyspace.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = q.read(func(v View) error {
		var err error
		data, err = v.StreamEvent(logentry.StreamID(id), pos)
		return err
	})
	return data, err
}

// StreamEventAt returns the bytes of the event at the position pos of the
// Stream streamID at the snapshot of the query, which reads one shard.
func (q *queryRead) StreamEventAt(streamID logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	var data []byte
	err := q.read(func(v View) error {
		var err error
		data, err = v.StreamEvent(streamID, pos)
		return err
	})
	return data, err
}

// Emit emits no event, because a query writes nothing.
func (q *queryRead) Emit(catalog.ObjectID, string, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	q.wroteOnce()
	return txn.Emitted{}, q.wrote()
}

// Cancel cancels no event, because a query writes nothing.
func (q *queryRead) Cancel(keyspace.Receipt) error {
	q.wroteOnce()
	return q.wrote()
}

// CancelNamed cancels no event, because a query writes nothing.
func (q *queryRead) CancelNamed(catalog.ObjectID, string, keyspace.Tenant, string) (bool, error) {
	q.wroteOnce()
	return false, q.wrote()
}

// Settle settles no delivery, because a query writes nothing.
func (q *queryRead) Settle(commitrequest.ConsumerSettle, bool) error {
	q.wroteOnce()
	return q.wrote()
}

// TakeDeadLetters takes no event of a DLQ, because a query writes nothing.
func (q *queryRead) TakeDeadLetters(catalog.ObjectID, catalog.ObjectID, string, bool) (*txn.DeadLetterTake, error) {
	q.wroteOnce()
	return nil, q.wrote()
}

// Seek moves no Consumer, because a query writes nothing.
func (q *queryRead) Seek(commitrequest.ConsumerSeek, string) error {
	q.wroteOnce()
	return q.wrote()
}

// Emits returns 0, because a query emits no event.
func (q *queryRead) Emits() int { return 0 }

// TruncateStream deletes no event, because a query writes nothing.
func (q *queryRead) TruncateStream(catalog.ObjectID, string, bool, string) { q.wroteOnce() }

// PurgeStreams deletes no event, because a query writes nothing.
func (q *queryRead) PurgeStreams(string) { q.wroteOnce() }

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
		if c.c != nil {
			errs = append(errs, c.c.Close())
			c.c = nil
		}
		if c.sharedC != nil {
			errs = append(errs, c.sharedC.Close())
			c.sharedC = nil
		}
	}
	q.cursors = nil
	errs = append(errs, q.snapshot.Close())
	if q.sharedSnapshot != nil {
		errs = append(errs, q.sharedSnapshot.Close())
	}
	q.closeErr = errors.Join(errs...)
	q.view, q.sharedView, q.err = nil, nil, err
}
