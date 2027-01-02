// Package snapshots defines the storage snapshot contracts, the registry of
// live snapshots with monotonic-clock expiry, the snapshot Handle implementing
// txn.Snapshot, and the test-only stale-view defect switch.
//
// # Invariants
//
//   - Snapshot.lsn, Snapshot.taken, and Snapshot.takenMono are immutable after
//     registration; only Registry.mu guards Snapshot.ended, Registry.live, and
//     Registry.ended.
//   - External callers cannot register unwatched entries directly: OpenHandle
//     registers a Handle owned snapshot, and Track atomically registers and
//     attaches a watcher.
//   - Expire and EndAll release Registry.mu before invoking expire callbacks,
//     because those callbacks call Release and reacquire mu.
//   - EndAll marks both live entries and subsequent registrations until Resume
//     with the ending error, and invokes watchers ordered by (lsn, taken).
//   - Handle.Close releases the registry entry, releases the catalog version,
//     and closes the View at most once via closeonce.Once.
package snapshots

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/closeonce"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Storage is the State Machine as snapshot readers ask it for the state at an
// LSN.
type Storage interface {
	// View returns a view of the last state that the State Machine applied.
	// It fails after the State Machine stopped.
	View() (View, error)
	// Wait returns a channel that closes when the State Machine applied the
	// entry at lsn, or stopped.
	Wait(lsn logentry.LSN) <-chan struct{}
	// Applied returns the LSN of the last entry that the State Machine
	// applied. It fails after the State Machine stopped.
	Applied() (logentry.LSN, error)
}

// View is the state at one LSN. The caller closes it.
type View interface {
	// Get returns the value at key.
	Get(key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys. A nil upper is after every key.
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	// ScanReverse calls fn with each key from lower up to upper and its
	// value, in the reverse order of the keys. A nil upper is after every
	// key.
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
	// Cursor returns a RangeCursor of the state. The caller closes it
	// before the view.
	Cursor() (cursor.RangeCursor, error)
	// StreamEvent returns the bytes of the event at the position pos of the
	// Stream id in the state.
	StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error)
	// LSN returns the LSN of the state.
	LSN() logentry.LSN
	// CatalogVersion returns the catalog version of the state: the LSN of
	// the last entry up to LSN that wrote or deleted a key of a kind of the
	// catalog. The view reads it with LSN, from the state that it reads, so
	// two views with one catalog version read the same catalog.
	CatalogVersion() logentry.LSN
	// LeaderTime returns the stamp of the entry whose state the view reads,
	// or None when no entry has been applied to that state.
	LeaderTime() opt.Val[ids.Stamp]
	// CatalogChangesSince returns copies of the catalog point keys mutated in
	// (from, LSN()] in chronological apply order, or ok == false when the
	// view cannot prove the complete delta.
	CatalogChangesSince(from logentry.LSN) (keys [][]byte, ok bool)
	// Columnar returns the columnar projection of the state, and false when
	// the view has none. The view holds the projection until it closes.
	Columnar() (colpart.State, bool)
	// Close ends the view.
	Close() error
}

// Journal is the Journal as a read asks it for the LSN that the read must see.
type Journal interface {
	// ReadLSN confirms with a quorum that the node is the leader, and
	// returns the LSN of the last committed entry. A request reads the
	// state at it or after it, so it reads every commit that returned
	// before it started. It fails when the node cannot confirm the
	// leadership, and the request must not read then.
	ReadLSN(ctx context.Context) (logentry.LSN, error)
}

// HoldMax is the longest monotonic duration for which a transaction or a query
// holds its snapshot: from when the leader took the snapshot, to the last read
// of a query, or to the commit of a transaction. A transaction or a query that
// holds its snapshot longer fails with SNAPSHOT_EXPIRED. The limit keeps
// bounded the old versions that a snapshot keeps on the disk.
const HoldMax = commitrequest.HoldMax

// defectStaleSnapshot gives a transaction that does not run alone, or a query,
// the view of the state that the leader took for the snapshot before it.
const defectStaleSnapshot = "snapshot_misses_last_commit"

// Holder identifies the kind of snapshot holder named in SNAPSHOT_EXPIRED.
type Holder uint8

const (
	HolderQuery Holder = iota + 1
	HolderTransaction
)

// String returns the holder phrasing used in SNAPSHOT_EXPIRED messages.
func (h Holder) String() string {
	switch h {
	case HolderQuery:
		return "the query"
	case HolderTransaction:
		return "the transaction"
	}
	return "the transaction"
}

// ReadLSN returns the LSN of the last committed entry of j, after j confirmed
// with a quorum that the node is the leader. It fails with the error of ctx
// when ctx ends first, and with LEADER_UNAVAILABLE when j cannot confirm the
// leadership.
func ReadLSN(ctx context.Context, j Journal) (logentry.LSN, error) {
	lsn, err := j.ReadLSN(ctx)
	switch {
	case err == nil:
		return lsn, nil
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return 0, err
	}
	return 0, dberr.New(reasons.LeaderUnavailable, "the node could not confirm with a quorum that it is the leader, so it reads no state that can miss a commit")
}

// StateStopped is the error of a transaction or a query that cannot read the
// state because the State Machine stopped after a failed write or closed.
func StateStopped() error {
	return dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no transaction and no query")
}

// ExpiredError returns the SNAPSHOT_EXPIRED error of holder, which held its
// snapshot for held.
func ExpiredError(holder Holder, held time.Duration) error {
	h := dberr.Sprintf("the transaction")
	if holder == HolderQuery {
		h = dberr.Sprintf("the query")
	}
	msg := dberr.Sprintf("%s held its snapshot for %s, which is over the limit of %s", h, dberr.DurationMsg(held), dberr.DurationMsg(HoldMax))
	if holder == HolderQuery {
		msg = dberr.Sprintf("%s; a new query that starts after the last row that arrived reads the rest", msg)
	}
	return dberr.NewMsg(reasons.SnapshotExpired, msg)
}

// Registry is the registry of the live snapshots: the states that the
// transactions and the queries in progress read. Its methods are safe for
// concurrent use.
type Registry struct {
	// now gives the monotonic clock reading used to measure snapshot lifetimes.
	now func() clock.Mono

	mu sync.Mutex
	// live maps each live snapshot to its holder that ends it when it
	// passed its limit, or to nil for a snapshot that its holder checks
	// itself.
	live map[*Snapshot]*watcher
	// ended is the error of EndAll until Resume, or nil. A snapshot that
	// the registry adds meanwhile is ended with it.
	ended error
}

// watcher is the holder of a watched snapshot: its kind in the message of
// SNAPSHOT_EXPIRED, and the function that ends the snapshot.
type watcher struct {
	holder Holder
	expire func(error)
}

// Snapshot is one live snapshot entry in a Registry. Its lsn, taken, and
// takenMono fields are immutable after registration.
type Snapshot struct {
	// lsn is the LSN of the state that the snapshot reads.
	lsn logentry.LSN
	// taken is the leader time at which the leader took the snapshot.
	taken time.Time
	// takenMono is the monotonic clock reading at which the snapshot was taken.
	takenMono clock.Mono
	// ended is the error of EndAll that ended the snapshot, or nil. The
	// mutex of the registry guards it.
	ended error
}

// LSN returns the LSN of the state that the snapshot reads.
func (s Snapshot) LSN() logentry.LSN { return s.lsn }

// Taken returns the leader time at which the leader took the snapshot.
func (s Snapshot) Taken() time.Time { return s.taken }

// TakenMono returns the monotonic clock reading at which the snapshot was taken.
func (s Snapshot) TakenMono() clock.Mono { return s.takenMono }

// NewRegistry returns an empty registry whose limit is measured on the
// monotonic clock that now gives.
func NewRegistry(now func() clock.Mono) *Registry {
	return &Registry{now: now, live: map[*Snapshot]*watcher{}}
}

// add registers the snapshot of the state at lsn taken at leader time taken
// and monotonic reading takenMono.
func (s *Registry) add(lsn logentry.LSN, taken time.Time, takenMono clock.Mono) *Snapshot {
	snap := &Snapshot{lsn: lsn, taken: taken, takenMono: takenMono}
	s.mu.Lock()
	defer s.mu.Unlock()
	snap.ended = s.ended
	s.live[snap] = nil
	return snap
}

// Track atomically registers a snapshot at (lsn, taken, takenMono) and watches
// it with holder and expire. If EndAll is already active, expire is called with
// the ending error immediately after releasing the registry lock.
func (s *Registry) Track(lsn logentry.LSN, taken time.Time, takenMono clock.Mono, holder Holder, expire func(error)) *Snapshot {
	snap := &Snapshot{lsn: lsn, taken: taken, takenMono: takenMono}
	s.mu.Lock()
	snap.ended = s.ended
	s.live[snap] = &watcher{holder: holder, expire: expire}
	ended := snap.ended
	s.mu.Unlock()
	if ended != nil {
		expire(ended)
	}
	return snap
}

// Watch makes expire end snap when snap passed its limit: expire gets the
// SNAPSHOT_EXPIRED error, which names holder. A snapshot that EndAll ended is
// ended at once through expire.
func (s *Registry) Watch(snap *Snapshot, holder Holder, expire func(error)) {
	s.mu.Lock()
	_, ok := s.live[snap]
	if ok {
		s.live[snap] = &watcher{holder: holder, expire: expire}
	}
	ended := snap.ended
	s.mu.Unlock()
	if ok && ended != nil {
		expire(ended)
	}
}

// Release removes snap from the registry.
func (s *Registry) Release(snap *Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.live, snap)
}

// Check returns SNAPSHOT_EXPIRED when the monotonic clock is more than HoldMax
// after snap was taken. It returns the error of EndAll when EndAll ended snap.
func (s *Registry) Check(snap *Snapshot, holder Holder) error {
	s.mu.Lock()
	ended := snap.ended
	s.mu.Unlock()
	if ended != nil {
		return ended
	}
	if held := s.now().Sub(snap.takenMono); held > HoldMax {
		return ExpiredError(holder, held)
	}
	return nil
}

// Expire ends each watched snapshot that passed its limit, through the
// function that Watch gave for it, with the error that names its holder.
func (s *Registry) Expire() {
	now := s.now()
	type ending struct {
		expire func(error)
		err    error
	}
	var ends []ending
	s.mu.Lock()
	for snap, w := range s.live {
		if held := now.Sub(snap.takenMono); w != nil && held > HoldMax {
			ends = append(ends, ending{w.expire, ExpiredError(w.holder, held)})
		}
	}
	s.mu.Unlock()
	// The functions release their snapshots, which takes mu.
	for _, e := range ends {
		e.expire(e.err)
	}
}

// EndAll ends each live snapshot with err: each watched one through the
// function that Watch gave for it, in the order of the LSNs and then of the
// leader times of the snapshots, and each other one at the next check of its
// holder. Each snapshot that the registry adds until Resume is ended with err
// too.
func (s *Registry) EndAll(err error) {
	type ending struct {
		snap   *Snapshot
		expire func(error)
	}
	var ends []ending
	s.mu.Lock()
	s.ended = err
	for snap, w := range s.live {
		snap.ended = err
		if w != nil {
			ends = append(ends, ending{snap, w.expire})
		}
	}
	s.mu.Unlock()
	slices.SortStableFunc(ends, func(a, b ending) int {
		return cmp.Or(cmp.Compare(a.snap.lsn, b.snap.lsn), a.snap.taken.Compare(b.snap.taken))
	})
	// The functions release their snapshots, which takes mu.
	for _, e := range ends {
		e.expire(err)
	}
}

// Resume makes the snapshots that the registry adds after it live, after
// EndAll.
func (s *Registry) Resume() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ended = nil
}

// Oldest returns the live snapshot with the lowest LSN, and false when no
// snapshot lives.
func (s *Registry) Oldest() (Snapshot, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var oldest *Snapshot
	for snap := range s.live {
		if oldest == nil || snap.lsn < oldest.lsn {
			oldest = snap
		}
	}
	if oldest == nil {
		return Snapshot{}, false
	}
	return *oldest, true
}

// Len returns the number of the live snapshots.
func (s *Registry) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.live)
}

// OldestAge returns the monotonic duration since the oldest live snapshot was
// taken, or 0 when no snapshot lives.
func (s *Registry) OldestAge() time.Duration {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	var age time.Duration
	for snap := range s.live {
		age = max(age, now.Sub(snap.takenMono))
	}
	return age
}

// Handle is a view of the state at one LSN, its entry in a Registry, and the
// decoded catalog of its catalog version, which it holds. It implements
// txn.Snapshot.
type Handle struct {
	View
	entry     *Snapshot
	snapshots *Registry
	catalog   *catalog.Version
	catalogs  *catalog.Versions
	closed    closeonce.Once
}

var _ txn.Snapshot = (*Handle)(nil)

// OpenHandle registers view in reg at taken and takenMono, takes its decoded
// catalog version from catalogs, and returns a Handle owning all three
// resources.
func OpenHandle(view View, reg *Registry, taken time.Time, takenMono clock.Mono, catalogs *catalog.Versions) *Handle {
	return &Handle{
		View:      view,
		entry:     reg.add(view.LSN(), taken, takenMono),
		snapshots: reg,
		catalog:   catalogs.Take(view.CatalogVersion()),
		catalogs:  catalogs,
	}
}

// Entry returns the registry entry owned by h.
func (h *Handle) Entry() *Snapshot { return h.entry }

// Registry returns the registry that tracks h.
func (h *Handle) Registry() *Registry { return h.snapshots }

// Taken returns the leader time at which the leader took the snapshot.
func (h *Handle) Taken() time.Time { return h.entry.taken }

// TakenMono returns the monotonic clock reading at which the snapshot was taken.
func (h *Handle) TakenMono() clock.Mono { return h.entry.takenMono }

// Catalog returns the decoded catalog of the catalog version of the state.
func (h *Handle) Catalog() *catalog.Version { return h.catalog }

// Check returns SNAPSHOT_EXPIRED when the transaction held the snapshot past
// its limit.
func (h *Handle) Check() error { return h.snapshots.Check(h.entry, HolderTransaction) }

// Columnar returns the columnar projection of the state of the view of h, and
// false when the view has none.
func (h *Handle) Columnar() (txn.ColumnarReader, bool) {
	state, ok := h.View.Columnar()
	if !ok {
		return nil, false
	}
	return txn.StateReader(state), true
}

// Close removes the snapshot from the registry, releases its catalog, and
// closes its view. A second Close does nothing and returns nil.
func (h *Handle) Close() error {
	return h.closed.Do(func() error {
		h.snapshots.Release(h.entry)
		h.catalogs.Release(h.catalog)
		return h.View.Close()
	})
}

// CloseIfOpen closes h when it is not nil.
func CloseIfOpen(h *Handle) error {
	if h == nil {
		return nil
	}
	return h.Close()
}

// HandleView adapts Handle as a View exposing colpart.State, whose Close
// closes the underlying Handle.
type HandleView struct{ *Handle }

// Columnar returns the columnar projection of the view of v.
func (v HandleView) Columnar() (colpart.State, bool) { return v.View.Columnar() }

// StaleDefect keeps the previous view under defectStaleSnapshot so a snapshot
// misses the last commit. Its methods are safe for concurrent use.
type StaleDefect struct {
	mu    sync.Mutex
	stale View
}

// Apply returns view unless defectStaleSnapshot is enabled, in which case it
// returns the previously stored view and retains view for the next call.
func (d *StaleDefect) Apply(storage Storage, view View) View {
	if !testport.Enabled || !testport.Defect(defectStaleSnapshot) {
		return view
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stale == nil {
		// The first snapshot under the defect keeps a second view of the
		// same state for the next one.
		if next, err := storage.View(); err == nil {
			d.stale = next
		}
		return view
	}
	old := d.stale
	d.stale = view
	return old
}
