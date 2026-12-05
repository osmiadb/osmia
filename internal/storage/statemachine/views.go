package statemachine

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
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

// Cursor returns a kv.Cursor of the state of v. The caller closes it before
// v.
func (v *View) Cursor() (kv.Cursor, error) { return v.tables.Cursor() }

// Close releases v.
func (v *View) Close() error { return v.tables.Close() }

// Views gives the state of a Machine to the goroutines that read it while
// the Journal applies entries to the Machine. Its methods are safe for
// concurrent use.
//
// The Machine publishes the LSN of each entry after it applied the entry,
// and View then reads the state at that LSN or at a later one.
type Views struct {
	tables kv.Store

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

// newViews returns the Views of a Machine on tables that starts at the LSN
// lsn, whose entry has the leader time at and catalog version catalog.
func newViews(tables kv.Store, lsn logentry.LSN, at time.Time, catalog logentry.LSN) *Views {
	return &Views{tables: tables, published: lsn, leaderTime: at, catalog: catalog}
}

// View returns a View of the state at the last LSN that the Machine
// published, or at a later LSN. The caller must close the View.
//
// View fails after the Machine stopped after a failed write, and after the
// Machine closed, with ErrClosed in the chain.
func (v *Views) View() (*View, error) {
	tables, err := v.view()
	if err != nil {
		return nil, fmt.Errorf("take a view of the state: %w", err)
	}
	data, err := tables.Applied()
	if err == nil {
		var r record
		if r, err = decodeRecord(data); err == nil {
			return &View{tables: tables, record: r}, nil
		}
	}
	if cerr := tables.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return nil, fmt.Errorf("take a view of the state: %w", err)
}

// view returns a view of the Table / State layer. Its applied record names
// the LSN of its state: the batch of each entry carries the record, and the
// Machine publishes the LSN after it wrote the batch.
func (v *Views) view() (kv.View, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.stopped != nil {
		return nil, v.stopped
	}
	return v.tables.View()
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

// publish publishes lsn, the LSN of the state that the Table / State layer
// holds, with at, the leader time of the entry at lsn, and catalog, the
// catalog version after the entry at lsn. It closes the channels of Wait up
// to lsn.
func (v *Views) publish(lsn logentry.LSN, at time.Time, catalog logentry.LSN) {
	v.mu.Lock()
	defer v.mu.Unlock()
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
