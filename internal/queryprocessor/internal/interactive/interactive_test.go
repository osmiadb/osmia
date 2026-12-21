package interactive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

type stubRef struct {
	conflict bool
	view     snapshots.View
}

func (r *stubRef) ReadIndex(context.Context) (logentry.LSN, error) { return 0, nil }
func (r *stubRef) View() (snapshots.View, error)                   { return r.view, nil }
func (r *stubRef) PublishedLSN() logentry.LSN                      { return 1 }
func (r *stubRef) Wait(context.Context, logentry.LSN) error        { return nil }
func (r *stubRef) Check(logentry.LSN, []commitrequest.Range) (commitrequest.Reason, int, bool) {
	return commitrequest.Conflict, 0, r.conflict
}

type stubView struct {
	snapshots.View
	lsn    logentry.LSN
	catVer logentry.LSN
}

func (v *stubView) LSN() logentry.LSN            { return v.lsn }
func (v *stubView) CatalogVersion() logentry.LSN { return v.catVer }
func (v *stubView) Close() error                 { return nil }

func TestLazySharedRejectsConflictAndCatalogMismatch(t *testing.T) {
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	local := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 5}, reg, time.Unix(10, 0), cats)
	defer func() { _ = local.Close() }()

	rowKey, err := tablekey.TableRowPrefix(42, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	coord := func(ref sharedrefs.Ref) *sharedrefs.Coordinator {
		return sharedrefs.NewCoordinator(sharedrefs.Deps{
			IsTenantShard:     true,
			ShardID:           "shard_1",
			Barrier:           nil,
			Ref:               ref,
			Snapshots:         reg,
			Catalogs:          cats,
			Now:               func() time.Time { return time.Unix(10, 0) },
			ReadLSN:           nil,
			ConfirmedSnapshot: nil,
			SnapshotAt:        nil,
			CatchUpCatalog:    nil,
			MinCatalogVersion: nil,
		})
	}

	mismatch := &lazyShared{
		sr:    coord(&stubRef{view: &stubView{lsn: 2, catVer: 6}}),
		snaps: reg,
		ctx:   t.Context(),
		local: local,
		floor: 1,
	}
	if err := mismatch.verify(rowKey); err == nil {
		t.Fatal("verify must fail when projection catalog version is newer than local")
	}

	conflict := &lazyShared{
		sr:    coord(&stubRef{conflict: true, view: &stubView{lsn: 2, catVer: 5}}),
		snaps: reg,
		ctx:   t.Context(),
		local: local,
		floor: 1,
	}
	if err := conflict.verify(rowKey); err == nil {
		t.Fatal("verify must fail when Ref.Check reports conflict")
	}
	_ = conflict.Close()
}

func TestSessionExpireSkipsWhenLockedAndEndsOnce(t *testing.T) {
	ended := 0
	gates := slotgate.New(func(_ string, n int) {
		if n == 0 {
			ended++
		}
	})
	if err := gates.Begin("INTERACTIVE"); err != nil {
		t.Fatal(err)
	}
	var it Session[struct{}]
	it.deps.Slots = gates
	it.deps.Kind = "INTERACTIVE"
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), cats)
	it.tx = txn.New(h, nil, nil)
	it.mu.Lock()
	it.expire(errors.New("must skip"))
	it.mu.Unlock()
	if it.tx == nil || ended != 0 {
		t.Fatal("expire must do nothing while session mutex is held")
	}
	boom := errors.New("expired")
	it.expire(boom)
	if it.tx != nil || !errors.Is(it.err, boom) || ended != 1 {
		t.Fatalf("expire = (tx=%v err=%v ended=%d), want (nil, boom, 1)", it.tx, it.err, ended)
	}
	it.end(errors.New("second"))
	if !errors.Is(it.err, boom) || ended != 1 {
		t.Fatalf("second end overwrote err=%v or double-ended=%d", it.err, ended)
	}
	_ = ids.ObjectID(0)
}
