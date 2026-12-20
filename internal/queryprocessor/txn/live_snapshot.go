package txn

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// snapshotGate holds a Snapshot behind an unexported field so package txn
// cannot invoke data or catalog read methods directly without passing through
// live. Immutable metadata, Close, and explicitly unguarded post-step reads
// use their named methods.
type snapshotGate struct {
	s Snapshot
}

func (g snapshotGate) present() bool { return g.s != nil }

func (g snapshotGate) live(acct *account.Transaction) (Snapshot, error) {
	if err := acct.Check(); err != nil {
		return nil, err
	}
	return g.s, nil
}

func (g snapshotGate) lsn() logentry.LSN { return g.s.LSN() }

func (g snapshotGate) taken() time.Time { return g.s.Taken() }

func (g snapshotGate) catalogVersion() logentry.LSN { return g.s.Catalog().Version() }

func (g snapshotGate) close() error { return g.s.Close() }

// unguarded returns the raw Snapshot without checking acct.Check(). Use only
// for Snapshot/SharedSnapshot getters, SnapshotCatalog construction (whose
// txCatalog methods call liveSnapshot), and post-step Request.
func (g snapshotGate) unguarded() Snapshot { return g.s }

// unguardedCatalog returns the catalog view over s without checking
// acct.Check(), for post-step Request.
func unguardedCatalog(t *Tx, s Snapshot) catalog.Reader {
	if t.schema.wroteCatalog {
		return catalog.Get(writesOver{t: t, state: s}.Get)
	}
	return s.Catalog().Reader(s.Get)
}

// liveSnapshot checks that t is live (no prior account failure, active
// request context, and unexpired snapshots) and returns its primary snapshot.
func liveSnapshot(t *Tx) (Snapshot, error) {
	return t.snapshot.live(t.acct)
}

// liveSnapshots checks that t is live once and returns both its primary and
// pinned Shard 0 snapshots.
func liveSnapshots(t *Tx) (primary, shared Snapshot, err error) {
	if err := t.acct.Check(); err != nil {
		return nil, nil, err
	}
	return t.snapshot.s, t.sharedSnapshot.s, nil
}

// editBitmapLive checks that t is live before buffering a bitmap chunk edit.
func editBitmapLive(t *Tx, chunkKey []byte, offset uint16, set bool) error {
	if err := t.CheckLive(); err != nil {
		return err
	}
	return t.writes.editBitmap(chunkKey, offset, set)
}

// Columnar returns the columnar projection of the state that t reads, and
// false when its snapshot has none. It fails when t failed before, its
// request context ended, or its snapshot expired.
func (t *Tx) Columnar() (Columnar, bool, error) {
	s, err := liveSnapshot(t)
	if err != nil {
		return nil, false, err
	}
	if _, ok := s.Columnar(); !ok {
		return nil, false, nil
	}
	return t, true, nil
}

// ColumnarView returns the projection of the snapshot that t reads, which
// holds the rows of the tenant kt of the table tableID, and false when the
// snapshot has none, when the table is SHARED, or when t wrote a key of the
// catalog: the statements of t then read tables whose definitions can
// differ from the definitions of the projection.
func (t *Tx) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (ColumnarReader, bool, error) {
	s, err := liveSnapshot(t)
	if err != nil {
		return nil, false, err
	}
	cr, ok := s.Columnar()
	if !ok || t.schema.wroteCatalog {
		return nil, false, nil
	}
	prefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, false, err
	}
	if shared, err := t.isSharedKey(prefix); err != nil || shared {
		return nil, false, err
	}
	return cr, true, nil
}

// Projected reports whether the projection of the snapshot that t reads
// holds a file of the table tableID, as ColumnarView gives it. It fails
// when the projection fails to read the files.
func (t *Tx) Projected(tableID ids.ObjectID) (bool, error) {
	cr, ok, err := t.ColumnarView(tableID, keyspace.NoTenant())
	if err != nil || !ok {
		return false, err
	}
	proj, err := cr.TableProjection(tableID)
	if err != nil {
		return false, err
	}
	return len(proj.Parts()) > 0, nil
}
