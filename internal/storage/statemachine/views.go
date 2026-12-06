package statemachine

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// ErrClosed is in the chain of the error of Views after the Machine closed.
var ErrClosed = errors.New("the state machine is closed")

// View is the Table / State layer at the LSN of one entry: the keys and their
// values right after the Machine applied that entry. The entries that the
// Machine applies later do not change what a View reads. This holds for a
// TableDeleteRange too: the View reads the keys of the range as they were
// before it.
//
// Get and Scan are those of kv.Reader. They are safe for concurrent use, also
// while the Machine applies entries. Close must not run at the same time as
// another method of the View. A View that stays open keeps on the disk the
// data that later entries replaced or deleted, so the caller closes it when
// it no longer reads. After the Machine closes, every method of a View
// returns an error with kv.ErrClosed in its chain.
type View struct {
	tables kv.View
	// record names the entry whose state v reads. v reads it from the
	// applied record of the same state of the layer as its keys.
	record record
	// cols reads the Columnar Store at the same state.
	cols *columnar.Snapshot
}

// LSN returns the LSN of the entry whose state v reads, or 0 for the empty
// state before the first entry.
func (v *View) LSN() logentry.LSN { return v.record.lsn }

// CatalogVersion returns the catalog version of the state that v reads: the
// LSN of the last entry up to LSN that wrote or deleted a key of a kind of
// the catalog. v reads it from the same applied record as LSN, so two Views
// with the same catalog version read the same keys of the catalog.
func (v *View) CatalogVersion() logentry.LSN { return v.record.catalog }

// Get returns the value at key in the state of v.
func (v *View) Get(key []byte) (value []byte, found bool, err error) {
	return v.tables.Get(key)
}

// Scan calls fn with each key from lower up to upper in the state of v, and
// its value, as kv.Reader does.
func (v *View) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.tables.Scan(lower, upper, fn)
}

// ScanReverse calls fn with each key from lower up to upper in the state of v,
// and its value, in reverse key order, as kv.Reader does.
func (v *View) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.tables.ScanReverse(lower, upper, fn)
}

// Cursor returns a kv.Cursor of the state of v. The caller closes it before
// v.
func (v *View) Cursor() (kv.Cursor, error) { return v.tables.Cursor() }

// Columnar returns the snapshot of the Columnar Store at the state of v: the
// parts that the keys of v name, and the rows of the MemParts up to the LSN
// of v. It stays usable until Close.
func (v *View) Columnar() *columnar.Snapshot { return v.cols }

// ScanColumnar calls fn with each row of the Append-Only table that the
// Columnar Store holds at the state of v, as columnar.Snapshot.Scan reads
// it: the rows of the tenant tenant alone when oneTenant is true, and of
// every tenant otherwise, whose time index values are from timeMin up to
// timeMax, both in the range. equal holds, by column ID, the canonical
// payloads of the values of a column that a row group must be able to hold
// to be read: a hint, as ScanOptions.Equal says. fn gets the tenant ID,
// the time index value, the sequence number, and the canonical value of
// each row, which it can keep. The arguments have only built-in types, so
// that a reader of the state declares the same method without an import
// of the Columnar Store.
func (v *View) ScanColumnar(table uint64, tenant string, oneTenant bool, timeMin, timeMax int64, equal map[uint32][][]byte, fn func(tenant string, time int64, seq uint64, value []byte) error) error {
	o := columnar.ScanOptions{HasTenant: oneTenant, Tenant: tenant, Times: true, TimeMin: timeMin, TimeMax: timeMax}
	for _, col := range slices.Sorted(maps.Keys(equal)) {
		o.Equal = append(o.Equal, columnar.EqualFilter{Column: col, Payloads: equal[col]})
	}
	return v.cols.Scan(table, o, func(r columnar.Row) error { return fn(r.Tenant, r.Time, r.Seq, r.Value) })
}

// Close releases v.
func (v *View) Close() error {
	v.cols.Close()
	return v.tables.Close()
}

// Views gives the state of a Machine to the goroutines that read it while
// the Journal applies entries to the Machine. Its methods are safe for
// concurrent use.
//
// The Machine publishes the LSN of each entry after it applied the entry,
// and View then reads the state at that LSN or at a later one.
type Views struct {
	tables kv.Store
	cols   *columnar.Store

	mu sync.Mutex
	// published is the last LSN that the Machine published, leaderTime is
	// the leader time of the entry at that LSN, and catalog is the catalog
	// version at that LSN.
	published  logentry.LSN
	leaderTime time.Time
	catalog    logentry.LSN
	// stopped holds the error of a Machine that stopped after a failed write,
	// or that closed. Then View fails.
	stopped error
	// replaying is true while the Machine applies the entries up to the LSN
	// of its Table / State layer to the Columnar Store alone. Then View
	// fails: the Columnar Store is behind the other layers.
	replaying bool
	// waiters holds the channels of Wait, in the order of their LSNs, each
	// LSN once.
	waiters []waiter
}

// waiter is a channel of Wait, which closes when the Machine publishes lsn.
type waiter struct {
	lsn  logentry.LSN
	done chan struct{}
}

// closedChan is a closed channel, which Wait returns when it need not wait.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// newViews returns the Views of a Machine on tables and cols that starts at
// the LSN lsn, with the leader time at and the catalog version catalog of
// the state of tables. replaying says that the Machine applies the entries
// after lsn up to the LSN of tables to the Columnar Store alone.
func newViews(tables kv.Store, cols *columnar.Store, lsn logentry.LSN, at time.Time, catalog logentry.LSN, replaying bool) *Views {
	return &Views{tables: tables, cols: cols, published: lsn, leaderTime: at, catalog: catalog, replaying: replaying}
}

// View returns a View of the state at the last LSN that the Machine
// published, or at a later LSN. The caller must close the View.
//
// View fails after the Machine stopped after a failed write, and after the
// Machine closed, with ErrClosed in the chain.
func (v *Views) View() (*View, error) {
	view, err := v.view()
	if err != nil {
		return nil, fmt.Errorf("take a view of the state: %w", err)
	}
	return view, nil
}

// view returns a view of the Table / State layer, and the snapshot of the
// Columnar Store that goes with it. Its applied record names the LSN of its
// state: the batch of each entry carries the record, and the Machine
// publishes the LSN after it wrote the batch. The Machine publishes the
// versions of the Columnar Store under the same lock, so the version of the
// snapshot holds what the view needs.
func (v *Views) view() (*View, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped != nil {
		return nil, v.stopped
	}
	if v.replaying {
		return nil, fmt.Errorf("the state machine applies the entries after LSN %d to the columnar store alone", v.published)
	}
	tables, err := v.tables.View()
	if err != nil {
		return nil, err
	}
	data, err := tables.Applied()
	if err == nil {
		var r record
		if r, err = decodeRecord(data); err == nil {
			var cols *columnar.Snapshot
			if cols, err = v.cols.Snapshot(tables, uint64(r.lsn)); err == nil {
				return &View{tables: tables, record: r, cols: cols}, nil
			}
		}
	}
	if cerr := tables.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return nil, err
}

// locked runs fn under the lock of the Views, which orders the
// publications of the versions of the Columnar Store with the views of the
// Table / State layer.
func (v *Views) locked(fn func()) {
	v.mu.Lock()
	defer v.mu.Unlock()
	fn()
}

// replayed publishes lsn, an entry that the Machine applied to the Columnar
// Store alone, with the leader time and the catalog version of the state of
// the Table / State layer. last says that the replay ends with it, so that a
// goroutine that the publication wakes can take a View.
func (v *Views) replayed(lsn logentry.LSN, last bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if last {
		v.replaying = false
	}
	v.publishLocked(lsn, v.leaderTime, v.catalog)
}

// Wait returns a channel that closes when the Machine published lsn or a
// later LSN, or when the Machine stopped after a failed write or closed. So
// after the channel closed, View returns a View at lsn or after, or fails.
//
// Wait is for an entry that the Journal committed. The Views keeps the
// channel until the Machine applies the entry, stops, or closes.
func (v *Views) Wait(lsn logentry.LSN) <-chan struct{} {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped != nil || v.published >= lsn {
		return closedChan
	}
	i, found := slices.BinarySearchFunc(v.waiters, lsn, func(w waiter, lsn logentry.LSN) int { return cmp.Compare(w.lsn, lsn) })
	if !found {
		v.waiters = slices.Insert(v.waiters, i, waiter{lsn: lsn, done: make(chan struct{})})
	}
	return v.waiters[i].done
}

// Applied returns the last LSN that the Machine published: the LSN at which
// it started, or the LSN of a later entry. It returns an error after the Machine stopped after a failed
// write, and after the Machine closed, with ErrClosed in the chain.
func (v *Views) Applied() (logentry.LSN, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.published, v.stopped
}

// LeaderTime returns the leader time of the entry at the LSN that Applied
// returns: the time that the next entry must not go back from. It returns
// the zero time for the empty state.
func (v *Views) LeaderTime() time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.leaderTime
}

// CatalogVersion returns the catalog version at the LSN that Applied returns.
func (v *Views) CatalogVersion() logentry.LSN {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.catalog
}

// publishLocked publishes lsn, the LSN of the state that the Table / State
// layer holds, with at, the leader time of the entry at lsn, and catalog,
// the catalog version after the entry at lsn. It closes the channels of Wait
// up to lsn. The caller holds the lock of v.
func (v *Views) publishLocked(lsn logentry.LSN, at time.Time, catalog logentry.LSN) {
	v.published, v.leaderTime, v.catalog = lsn, at, catalog
	n := 0
	for n < len(v.waiters) && v.waiters[n].lsn <= lsn {
		close(v.waiters[n].done)
		n++
	}
	v.waiters = slices.Delete(v.waiters, 0, n)
}

// stop makes View fail with err, and closes every channel of Wait. An
// earlier error stays.
func (v *Views) stop(err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped == nil {
		v.stopped = err
	}
	for _, w := range v.waiters {
		close(w.done)
	}
	v.waiters = nil
}
