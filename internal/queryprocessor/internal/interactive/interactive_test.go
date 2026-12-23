package interactive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

type stubBarrier struct{}

func (stubBarrier) WaitRefTickets(context.Context, keyspace.Tenant) error { return nil }
func (stubBarrier) WaitAllRefTickets(context.Context) error               { return nil }

func TestLazySharedRejectsConflictAndCatalogMismatch(t *testing.T) {
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	local := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 5}, reg, time.Unix(10, 0), cats)
	defer func() {
		if err := local.Close(); err != nil {
			t.Errorf("local.Close: %v", err)
		}
	}()

	rowKey, err := tablekey.TableRowPrefix(42, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	refAccess := func(ref sharedrefs.Ref) sharedrefs.RefAccess {
		role, err := sharedrefs.TenantShard(sharedrefs.TenantAccess{
			ShardID: "shard_1",
			Barrier: stubBarrier{},
			Ref:     ref,
		})
		if err != nil {
			t.Fatal(err)
		}
		coord := sharedrefs.NewCoordinator(sharedrefs.Deps{
			Role:              role,
			Snapshots:         reg,
			Catalogs:          cats,
			Now:               func() time.Time { return time.Unix(10, 0) },
			ReadLSN:           nil,
			ConfirmedSnapshot: nil,
			SnapshotAt:        nil,
			CatchUpCatalog:    nil,
			MinCatalogVersion: nil,
		})
		ta, ok := coord.TenantAccess()
		if !ok {
			t.Fatal("tenant coordinator has no TenantAccess")
		}
		return ta.RefAccess
	}

	mismatchRef := &stubRef{view: &stubView{lsn: 2, catVer: 6}}
	mismatch := &lazyShared{
		ref:   refAccess(mismatchRef),
		snaps: reg,
		ctx:   t.Context(),
		local: local,
		floor: 1,
	}
	if err := mismatch.verify(rowKey); err == nil {
		t.Fatal("verify must fail when projection catalog version is newer than local")
	}

	conflictRef := &stubRef{conflict: true, view: &stubView{lsn: 2, catVer: 5}}
	conflict := &lazyShared{
		ref:   refAccess(conflictRef),
		snaps: reg,
		ctx:   t.Context(),
		local: local,
		floor: 1,
	}
	if err := conflict.verify(rowKey); err == nil {
		t.Fatal("verify must fail when Ref.Check reports conflict")
	}
	if err := conflict.Close(); err != nil {
		t.Fatalf("conflict.Close: %v", err)
	}
}

func TestSessionExpireSkipsWhenLockedAndEndsOnce(t *testing.T) {
	ended := 0
	gates := slotgate.New(func(_ slotgate.Kind, n int) {
		if n == 0 {
			ended++
		}
	})
	if err := gates.Begin(slotgate.KindInteractive); err != nil {
		t.Fatal(err)
	}
	var it Session[struct{}]
	it.deps.Slots = gates
	it.deps.Kind = slotgate.KindInteractive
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
}

func TestRecordStepAuthBoundsInternalBytesWithoutChargingReadRecord(t *testing.T) {
	reg := snapshots.NewRegistry(func() time.Time { return time.Unix(10, 0) })
	cats := catalog.NewVersions()
	h := snapshots.OpenHandle(&stubView{lsn: 1, catVer: 1}, reg, time.Unix(10, 0), cats)
	defer func() {
		if err := h.Close(); err != nil {
			t.Errorf("h.Close: %v", err)
		}
	}()
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	it := &Session[struct{}]{
		tx:        txn.New(h, nil, req),
		admission: admitOwn{},
	}
	hooks := it.stepHooks(0)
	pe := idempotency.ObjectPrivilege(idempotency.PrivTargetTable, authz.PrivInsert, ids.ObjectID(1), ids.ObjectID(2))
	audit := AuditEntry{Statement: dberr.Sprintf("CREATE TABLE public.audit_test_table (id INT64, PRIMARY KEY (id))")}
	if err := hooks.RecordStepAuth([]idempotency.PrivilegeEntry{pe, pe}, false, opt.Some(audit)); err != nil {
		t.Fatalf("first RecordStepAuth: %v", err)
	}
	if got := it.tx.Account().ReadRecord(); got != 0 {
		t.Fatalf("RecordStepAuth charged read_record = %d, want 0", got)
	}
	ck, err := pe.CanonicalKey()
	if err != nil {
		t.Fatal(err)
	}
	wantBytes := int64(len(ck) + len(audit.Statement.String()))
	if it.authBytes != wantBytes {
		t.Fatalf("it.authBytes = %d, want %d (deduplicated privilege key + audit statement)", it.authBytes, wantBytes)
	}
	if len(it.privs) != 1 || len(it.audits) != 1 {
		t.Fatalf("len(privs)=%d len(audits)=%d, want 1 and 1", len(it.privs), len(it.audits))
	}
	// Repeating the same privilege with no audit adds zero bytes.
	if err := hooks.RecordStepAuth([]idempotency.PrivilegeEntry{pe}, false, opt.None[AuditEntry]()); err != nil {
		t.Fatalf("duplicate RecordStepAuth: %v", err)
	}
	if it.authBytes != wantBytes {
		t.Fatalf("duplicate privilege changed authBytes from %d to %d", wantBytes, it.authBytes)
	}
	// Exceeding maxSessionAuthBytes fails with TX_TOO_LARGE without setting limit=read_record.
	it.authBytes = maxSessionAuthBytes - 10
	bigAudit := AuditEntry{Statement: dberr.Sprintf("CREATE TABLE public.overflow (id INT64)")}
	err = hooks.RecordStepAuth(nil, false, opt.Some(bigAudit))
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.TxTooLarge {
		t.Fatalf("overflow RecordStepAuth err = %v, want TX_TOO_LARGE", err)
	}
	if lim, hasLim := de.Value(reasons.MetadataLimit); hasLim && lim == "read_record" {
		t.Fatalf("overflow RecordStepAuth falsely reported limit=read_record")
	}
	if got := it.tx.Account().ReadRecord(); got != 0 {
		t.Fatalf("overflow RecordStepAuth charged read_record = %d, want 0", got)
	}
}
