package multiview

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// SingleView is the exec.SnapshotContext of a single-shard query (optionally
// paired with a pinned SHARED-table projection snapshot). It copies scan
// results in bounded chunks so no storage iterator remains open while waiting
// on the client.
type SingleView struct {
	snapshot       *snapshots.Handle
	sharedSnapshot *snapshots.Handle
	acct           *account.Transaction
	sharedTables   map[catalog.ObjectID]bool

	mu         sync.Mutex
	view       snapshots.View
	sharedView snapshots.View
	err        error
	closeErr   error
	cursors    []*queryCursor
	cv         *viewColumnar
}

var (
	_ exec.SnapshotContext = (*SingleView)(nil)
	_ txn.ColumnarSnapshot = (*SingleView)(nil)
)

// NewSingleView constructs a SingleView over s and optional shared projection
// snapshot shared, bound to req's transaction account.
func NewSingleView(s, shared *snapshots.Handle, req *account.Request) *SingleView {
	q := &SingleView{snapshot: s, sharedSnapshot: shared, view: s.View}
	if shared != nil {
		q.sharedView = shared.View
	}
	check := func() error { return s.Registry().Check(s.Entry(), snapshots.HolderQuery) }
	if shared != nil {
		check = func() error {
			if err := s.Registry().Check(s.Entry(), snapshots.HolderQuery); err != nil {
				return err
			}
			return shared.Registry().Check(shared.Entry(), snapshots.HolderQuery)
		}
	}
	q.acct = req.Transaction(check)
	return q
}

// Account returns the transaction account owned by q.
func (q *SingleView) Account() *account.Transaction { return q.acct }

func (q *SingleView) isSharedKey(key []byte) (bool, error) {
	if q.sharedSnapshot == nil {
		return false, nil
	}
	tid, ok := keyroute.RowDataTable(key)
	if !ok || tid == 0 {
		return false, nil
	}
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

// SnapshotColumnar returns q as a txn.ColumnarSnapshot.
func (q *SingleView) SnapshotColumnar() (txn.ColumnarSnapshot, bool, error) { return q, true, nil }

// SnapshotColumnarView returns the columnar reader for tableID unless q reads
// it from the SHARED projection snapshot.
func (q *SingleView) SnapshotColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	prefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, false, err
	}
	if shared, err := q.isSharedKey(prefix); err != nil || shared {
		return nil, false, err
	}
	cv, ok, err := q.columnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return cv, true, nil
}

// SnapshotProjected reports whether q's columnar projection holds any file for
// tableID.
func (q *SingleView) SnapshotProjected(tableID ids.ObjectID) (bool, error) {
	cv, ok, err := q.SnapshotColumnarView(tableID, keyspace.NoTenant())
	if err != nil || !ok {
		return false, err
	}
	proj, err := cv.TableProjection(tableID)
	if err != nil {
		return false, err
	}
	return len(proj.Parts()) > 0, nil
}

func (q *SingleView) columnar() (*viewColumnar, bool, error) {
	if q.cv != nil {
		return q.cv, true, nil
	}
	var (
		state colpart.State
		ok    bool
	)
	if err := q.read(func(v snapshots.View) error {
		state, ok = v.Columnar()
		return nil
	}); err != nil || !ok {
		return nil, false, err
	}
	q.cv = &viewColumnar{state: state, read: q.read, decode: q.read}
	return q.cv, true, nil
}

func (q *SingleView) read(fn func(v snapshots.View) error) error {
	return q.readView(false, fn)
}

func (q *SingleView) readView(shared bool, fn func(v snapshots.View) error) error {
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

// Get returns the value at key for bindSource.
func (q *SingleView) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return q.get(key)
}

// LookupRange scans [lower, upper) over q's snapshot without recording reads.
func (q *SingleView) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return q.SnapshotLookupRange(lower, upper, fn)
}

// AuthSnapshot returns the decoded auth catalog snapshot at q's snapshot.
func (q *SingleView) AuthSnapshot() (catalog.AuthSnapshot, error) {
	var out catalog.AuthSnapshot
	err := q.read(func(v snapshots.View) error {
		var aerr error
		out, aerr = q.snapshot.Catalog().Auth(v.Scan)
		return aerr
	})
	return out, err
}

func (q *SingleView) get(key []byte) (value []byte, found bool, err error) {
	shared, err := q.isSharedKey(key)
	if err != nil {
		return nil, false, err
	}
	err = q.readView(shared, func(v snapshots.View) error {
		value, found, err = v.Get(key)
		return err
	})
	return value, found, err
}

func (q *SingleView) Catalog() catalog.Reader         { return q.snapshot.Catalog().Reader(q.get) }
func (q *SingleView) SnapshotCatalog() catalog.Reader { return q.Catalog() }
func (q *SingleView) CatalogVersion() logentry.LSN    { return q.snapshot.Catalog().Version() }
func (q *SingleView) WroteCatalog() bool              { return false }

func (q *SingleView) SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return q.chunks(shared, lower, upper, fn, func(v snapshots.View) (scanner, error) { return v, nil })
}

func (q *SingleView) SnapshotLookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return q.chunksReverse(shared, lower, upper, fn, func(v snapshots.View) (scanner, error) { return v, nil })
}

func (q *SingleView) SnapshotLookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	shared, err := q.isSharedKey(lower)
	if err != nil {
		return nil, nil, false, err
	}
	return q.lookupEdge(shared, lower, upper, false)
}

func (q *SingleView) SnapshotLookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	shared, err := q.isSharedKey(lower)
	if err != nil {
		return nil, nil, false, err
	}
	return q.lookupEdge(shared, lower, upper, true)
}

func (q *SingleView) lookupEdge(shared bool, lower, upper []byte, reverse bool) (key, value []byte, found bool, err error) {
	err = q.readView(shared, func(v snapshots.View) error {
		visit := func(k, val []byte) error {
			key = bytes.Clone(k)
			value = bytes.Clone(val)
			found = true
			return errEdgeFound
		}
		if reverse {
			return v.ScanReverse(lower, upper, visit)
		}
		return v.Scan(lower, upper, visit)
	})
	if errors.Is(err, errEdgeFound) {
		return key, value, true, nil
	}
	return nil, nil, false, err
}

func (q *SingleView) chunks(shared bool, lower, upper []byte, fn func(key, value []byte) error, by func(v snapshots.View) (scanner, error)) error {
	for {
		var c chunk
		err := q.readView(shared, func(v snapshots.View) error {
			sc, err := by(v)
			if err != nil {
				return err
			}
			cs := chunkedScanner{Mode: scanForward}
			c, err = cs.Finish(sc.Scan(lower, upper, cs.Visitor(context.Background())))
			return err
		})
		if err != nil {
			return err
		}
		if err := c.Emit(fn); err != nil {
			return err
		}
		next, ok := c.Next.Get()
		if !ok {
			return nil
		}
		lower = next
	}
}

func (q *SingleView) chunksReverse(shared bool, lower, upper []byte, fn func(key, value []byte) error, by func(v snapshots.View) (scanner, error)) error {
	for {
		var c chunk
		err := q.readView(shared, func(v snapshots.View) error {
			sc, err := by(v)
			if err != nil {
				return err
			}
			cs := chunkedScanner{Mode: scanReverse}
			c, err = cs.Finish(sc.ScanReverse(lower, upper, cs.Visitor(context.Background())))
			return err
		})
		if err != nil {
			return err
		}
		if err := c.Emit(fn); err != nil {
			return err
		}
		next, ok := c.Next.Get()
		if !ok {
			return nil
		}
		upper = next
	}
}

func (q *SingleView) SnapshotCursor() (txn.ReadCursor, error) {
	var c *queryCursor
	err := q.read(func(v snapshots.View) error {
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

type queryCursor struct {
	q       *SingleView
	c       cursor.RangeCursor
	sharedC cursor.RangeCursor
}

func (c *queryCursor) cursorFor(shared bool, v snapshots.View) (cursor.RangeCursor, error) {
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

func (c *queryCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := c.q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return c.q.chunks(shared, lower, upper, fn, func(v snapshots.View) (scanner, error) { return c.cursorFor(shared, v) })
}

func (c *queryCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	shared, err := c.q.isSharedKey(lower)
	if err != nil {
		return err
	}
	return c.q.chunksReverse(shared, lower, upper, fn, func(v snapshots.View) (scanner, error) { return c.cursorFor(shared, v) })
}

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

func (q *SingleView) SnapshotLookup(key []byte) ([]byte, bool, error) { return q.get(key) }
func (q *SingleView) Tenant() tenant.Key                              { return q.acct.Request().Tenant() }
func (q *SingleView) Time() time.Time                                 { return q.snapshot.Taken() }

func (q *SingleView) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	id, _, _, err := streamkey.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = q.read(func(v snapshots.View) error {
		var err error
		data, err = v.StreamEvent(logentry.StreamID(id), pos)
		return err
	})
	return data, err
}

func (q *SingleView) StreamEventAt(streamID logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	var data []byte
	err := q.read(func(v snapshots.View) error {
		var err error
		data, err = v.StreamEvent(streamID, pos)
		return err
	})
	return data, err
}

// Expire closes q's view with err if q is not currently inside a read call.
func (q *SingleView) Expire(err error) {
	if !q.mu.TryLock() {
		return
	}
	defer q.mu.Unlock()
	if q.view != nil {
		q.closeView(err)
	}
}

// Close closes q's open cursors and snapshots, releases any held
// heavy-statement seat, and returns any close error.
func (q *SingleView) Close() error {
	if q.acct != nil {
		q.acct.ReleaseTurn()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.view != nil {
		q.closeView(errQueryEnded)
	}
	return q.closeErr
}

func (q *SingleView) closeView(err error) {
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
