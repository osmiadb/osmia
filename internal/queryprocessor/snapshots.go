package queryprocessor

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// snapshotHoldMax is the longest leader time for which a transaction or a
// query holds its snapshot: from the leader time at which the leader took
// the snapshot, to the last read of a query, or to the commit of a
// transaction. A transaction or a query that holds its snapshot longer fails
// with SNAPSHOT_EXPIRED. The limit keeps bounded the old versions that a
// snapshot keeps on the disk.
const snapshotHoldMax = 5 * time.Minute

// Snapshots is the registry of the live snapshots: the states that the
// transactions and the queries in progress read. Its methods are safe for
// concurrent use.
type Snapshots struct {
	// now gives the leader time.
	now func() time.Time

	mu sync.Mutex
	// live maps each live snapshot to its holder that ends it when it
	// passed its limit, or to nil for a snapshot that its holder checks
	// itself.
	live map[*Snapshot]*watcher
	// ended is the error of endAll until resume, or nil. A snapshot that
	// the registry adds meanwhile is ended with it.
	ended error
}

// watcher is the holder of a watched snapshot: its name in the message of
// SNAPSHOT_EXPIRED, and the function that ends the snapshot.
type watcher struct {
	holder string
	expire func(error)
}

// Snapshot is one live snapshot.
type Snapshot struct {
	// LSN is the LSN of the state that the snapshot reads.
	LSN logentry.LSN
	// Taken is the leader time at which the leader took the snapshot.
	Taken time.Time
	// ended is the error of endAll that ended the snapshot, or nil. The
	// mutex of the registry guards it.
	ended error
}

// newSnapshots returns an empty registry whose limit is measured in the
// leader time that now gives.
func newSnapshots(now func() time.Time) *Snapshots {
	return &Snapshots{now: now, live: map[*Snapshot]*watcher{}}
}

// add registers the snapshot of the state at lsn that the leader took at
// the leader time taken.
func (s *Snapshots) add(lsn logentry.LSN, taken time.Time) *Snapshot {
	snap := &Snapshot{LSN: lsn, Taken: taken}
	s.mu.Lock()
	defer s.mu.Unlock()
	snap.ended = s.ended
	s.live[snap] = nil
	return snap
}

// watch makes expire end snap when snap passed its limit: expire gets the
// SNAPSHOT_EXPIRED error, which names holder. The holder of a snapshot that
// can wait for a long time between its reads gives such a function: a query
// that waits for its client, or an interactive transaction that waits for
// the next message of its client.
//
// A snapshot that endAll ended is ended at once through expire.
func (s *Snapshots) watch(snap *Snapshot, holder string, expire func(error)) {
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

// release removes snap from the registry.
func (s *Snapshots) release(snap *Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.live, snap)
}

// check returns SNAPSHOT_EXPIRED when the leader time is more than
// snapshotHoldMax after the leader took snap. holder names what holds snap
// in the message of the error.
//
// It returns the error of endAll when endAll ended snap.
func (s *Snapshots) check(snap *Snapshot, holder string) error {
	s.mu.Lock()
	ended := snap.ended
	s.mu.Unlock()
	if ended != nil {
		return ended
	}
	if held := s.now().Sub(snap.Taken); held > snapshotHoldMax {
		return snapshotExpired(holder, held)
	}
	return nil
}

// expire ends each watched snapshot that passed its limit, through the
// function that watch gave for it, with the error that names its holder.
// The snapshots that their holders check themselves stay.
func (s *Snapshots) expire() {
	now := s.now()
	type ending struct {
		expire func(error)
		err    error
	}
	var ends []ending
	s.mu.Lock()
	for snap, w := range s.live {
		if held := now.Sub(snap.Taken); w != nil && held > snapshotHoldMax {
			ends = append(ends, ending{w.expire, snapshotExpired(w.holder, held)})
		}
	}
	s.mu.Unlock()
	// The functions release their snapshots, which takes mu.
	for _, e := range ends {
		e.expire(e.err)
	}
}

// endAll ends each live snapshot with err: each watched one through the
// function that watch gave for it, in the order of the LSNs and then of the
// leader times of the snapshots, and each other one at the next check of
// its holder. Each snapshot that the registry adds until resume is ended
// with err too.
func (s *Snapshots) endAll(err error) {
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
		return cmp.Or(cmp.Compare(a.snap.LSN, b.snap.LSN), a.snap.Taken.Compare(b.snap.Taken))
	})
	// The functions release their snapshots, which takes mu.
	for _, e := range ends {
		e.expire(err)
	}
}

// resume makes the snapshots that the registry adds after it live, after
// endAll.
func (s *Snapshots) resume() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ended = nil
}

// The holders of snapshots, as the message of SNAPSHOT_EXPIRED names them.
const (
	holderQuery       = "the query"
	holderTransaction = "the transaction"
)

// snapshotExpired returns the SNAPSHOT_EXPIRED error of holder, which held
// its snapshot for the leader time held.
func snapshotExpired(holder string, held time.Duration) error {
	h := dberr.Sprintf("the transaction")
	if holder == holderQuery {
		h = dberr.Sprintf("the query")
	}
	msg := dberr.Sprintf("%s held its snapshot for %s of leader time, which is over the limit of %s", h, dberr.DurationMsg(held), dberr.DurationMsg(snapshotHoldMax))
	if holder == holderQuery {
		msg = dberr.Sprintf("%s; a new query that starts after the last row that arrived reads the rest", msg)
	}
	return dberr.NewMsg(reasons.SnapshotExpired, msg)
}

// Oldest returns the live snapshot with the lowest LSN, and false when no
// snapshot lives. The writes of an entry after its LSN are not read by any
// live snapshot.
func (s *Snapshots) Oldest() (Snapshot, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var oldest *Snapshot
	for snap := range s.live {
		if oldest == nil || snap.LSN < oldest.LSN {
			oldest = snap
		}
	}
	if oldest == nil {
		return Snapshot{}, false
	}
	return *oldest, true
}

// Len returns the number of the live snapshots.
func (s *Snapshots) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.live)
}

// OldestAge returns the leader time since the leader took the oldest live
// snapshot: the leader time now, less the leader time at which the leader
// took it. The limit of a snapshot is on the same time, so the age reaches
// snapshotHoldMax at the limit. OldestAge returns 0 when no snapshot lives.
func (s *Snapshots) OldestAge() time.Duration {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	var age time.Duration
	for snap := range s.live {
		age = max(age, now.Sub(snap.Taken))
	}
	return age
}
