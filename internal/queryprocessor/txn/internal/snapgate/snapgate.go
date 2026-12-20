// Package snapgate holds a transaction's primary snapshot and optional pinned
// Shard 0 snapshot behind unexported fields. Callers read immutable metadata
// or close the snapshots directly, while data and catalog reads must pass
// through Live, LiveBoth, or explicitly named PostStep.
package snapgate

import (
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// Meta is the immutable metadata and lifecycle surface of a snapshot that Gate
// reads without checking liveness.
type Meta interface {
	LSN() logentry.LSN
	Taken() time.Time
	Catalog() *catalog.Version
	Check() error
	Close() error
}

// Gate owns a transaction's primary snapshot, optional pinned Shard 0
// snapshot, and closed lifecycle flag. Its snapshot fields are unexported so
// callers outside this package cannot invoke data or catalog read methods
// without passing through Live, LiveBoth, or PostStep.
type Gate[S interface {
	Meta
	comparable
}] struct {
	primary S
	shared  S
	acct    *account.Transaction
	closed  bool
}

// New binds primary and optional shared (pass the zero value when unused) to a
// new transaction account for req, returning the Gate and that account. The
// account checks expiry on primary and, when present, on shared.
func New[S interface {
	Meta
	comparable
}](primary, shared S, req *account.Request) (Gate[S], *account.Transaction) {
	var zero S
	check := primary.Check
	if shared != zero {
		check = func() error {
			if err := primary.Check(); err != nil {
				return err
			}
			return shared.Check()
		}
	}
	acct := req.Transaction(check)
	return Gate[S]{primary: primary, shared: shared, acct: acct}, acct
}

// Live checks that the transaction is live and returns its primary snapshot.
func (g *Gate[S]) Live() (S, error) {
	if err := g.acct.Check(); err != nil {
		var zero S
		return zero, err
	}
	return g.primary, nil
}

// LiveBoth checks that the transaction is live once and returns both its
// primary snapshot and optional pinned Shard 0 snapshot.
func (g *Gate[S]) LiveBoth() (primary, shared S, err error) {
	if err := g.acct.Check(); err != nil {
		var zero S
		return zero, zero, err
	}
	return g.primary, g.shared, nil
}

// PostStep returns the primary snapshot without checking liveness. Callers
// must restrict it to post-step commit processing and catalog reader
// construction whose lookups check Live.
func (g *Gate[S]) PostStep() S { return g.primary }

// HasShared reports whether the gate holds a pinned Shard 0 snapshot.
func (g *Gate[S]) HasShared() bool {
	var zero S
	return g.shared != zero
}

// LSN returns the LSN of the primary snapshot.
func (g *Gate[S]) LSN() logentry.LSN { return g.primary.LSN() }

// SharedLSN returns the LSN of the pinned Shard 0 snapshot. Callers must check
// HasShared first.
func (g *Gate[S]) SharedLSN() logentry.LSN { return g.shared.LSN() }

// Taken returns the leader time at which the primary snapshot was taken.
func (g *Gate[S]) Taken() time.Time { return g.primary.Taken() }

// CatalogVersion returns the catalog version of the primary snapshot.
func (g *Gate[S]) CatalogVersion() logentry.LSN { return g.primary.Catalog().Version() }

// Close ends the primary snapshot and optional pinned Shard 0 snapshot. A
// second call does nothing.
func (g *Gate[S]) Close() error {
	if g.closed {
		return nil
	}
	g.closed = true
	var zero S
	err := g.primary.Close()
	if g.shared != zero {
		err = errors.Join(err, g.shared.Close())
	}
	return err
}
