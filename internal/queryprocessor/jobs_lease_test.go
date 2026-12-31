package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestMetaLeaseAcquireReleaseAndSync(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	metaProc := newEnv(t, true).start(t, clk)
	batch(t, metaProc, step("CREATE TABLE lease_t (id INT64, k INT64, PRIMARY KEY (id))"))
	tblID := tableIDOf(t, metaProc, "lease_t")
	coord := NewJobCoordinator(metaProc)

	// Missing table -> OBJECT_NOT_FOUND.
	_, err := coord.AcquireTableJobLease(t.Context(), tblID+999, "shard_1")
	wantReason(t, "Acquire missing table", err, reasons.ObjectNotFound)

	// Acquire writes epoch = CommitPos.LSN even when key already exists (A36-L2).
	ep1, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
	if err != nil || ep1 == 0 {
		t.Fatalf("Acquire 1 = (%d, %v), want non-zero epoch", ep1, err)
	}
	ep2, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
	if err != nil || ep2 <= ep1 {
		t.Fatalf("Acquire 2 = (%d, %v), want epoch > %d", ep2, err, ep1)
	}

	// Out-of-order Release(ep1) is a no-op because stored epoch is ep2.
	if err := coord.ReleaseTableJobLease(t.Context(), tblID, "shard_1", ep1); err != nil {
		t.Fatalf("stale Release: %v", err)
	}
	if got := readStoredLease(t, metaProc, tblID, "shard_1"); got != ep2 {
		t.Fatalf("stored lease after stale Release = %d, want %d", got, ep2)
	}

	// PendingDDL does NOT block AcquireTableJobLease.
	_ = startAddIndexForTest(t, metaProc, "lease_t", "k")
	ep3, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
	if err != nil || ep3 <= ep2 {
		t.Fatalf("Acquire with PendingDDL = (%d, %v), want epoch > %d", ep3, err, ep2)
	}

	// Sync protects table in protected, updates mismatched epoch, deletes orphan.
	batch(t, metaProc, step("CREATE TABLE orphan_t (id INT64, PRIMARY KEY (id))"))
	orphanTbl := tableIDOf(t, metaProc, "orphan_t")
	if _, err := coord.AcquireTableJobLease(t.Context(), orphanTbl, "shard_1"); err != nil {
		t.Fatal(err)
	}
	boundLSN, err := metaProc.readLSN(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	bound := ids.LeaseEpoch(boundLSN)
	deleted, err := coord.SyncShardTableJobLeases(t.Context(), "shard_1", bound, map[ids.ObjectID]ids.LeaseEpoch{tblID: ep3 + 10}, nil, joblease.SyncForeground)
	if err != nil || deleted != 1 {
		t.Fatalf("SyncShardTableJobLeases = (%d, %v), want (1, nil)", deleted, err)
	}
	if got := readStoredLease(t, metaProc, tblID, "shard_1"); got != ep3+10 {
		t.Fatalf("stored lease after Sync replace = %d, want %d", got, ep3+10)
	}
	if got := readStoredLease(t, metaProc, orphanTbl, "shard_1"); got != 0 {
		t.Fatalf("orphan lease survived Sync: epoch=%d", got)
	}

	// Leases with epoch > bound survive both deletion and downgrade.
	ep4, err := coord.AcquireTableJobLease(t.Context(), orphanTbl, "shard_1")
	if err != nil || ep4 <= bound {
		t.Fatalf("Acquire orphanTbl = (%d, %v), want > %d", ep4, err, bound)
	}
	ep5, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
	if err != nil || ep5 <= ep4 {
		t.Fatalf("Acquire tblID after bound = (%d, %v), want > %d", ep5, err, ep4)
	}
	deleted, err = coord.SyncShardTableJobLeases(t.Context(), "shard_1", bound, map[ids.ObjectID]ids.LeaseEpoch{tblID: ep3 + 10}, nil, joblease.SyncForeground)
	if err != nil || deleted != 0 {
		t.Fatalf("bounded Sync = (%d, %v), want (0, nil)", deleted, err)
	}
	if got := readStoredLease(t, metaProc, orphanTbl, "shard_1"); got != ep4 {
		t.Fatalf("post-bound lease deleted: got %d, want %d", got, ep4)
	}
	if got := readStoredLease(t, metaProc, tblID, "shard_1"); got != ep5 {
		t.Fatalf("post-bound lease downgraded: got %d, want %d", got, ep5)
	}

	// Matching Release deletes the key.
	if err := coord.ReleaseTableJobLease(t.Context(), tblID, "shard_1", ep5); err != nil {
		t.Fatal(err)
	}
	if got := readStoredLease(t, metaProc, tblID, "shard_1"); got != 0 {
		t.Fatalf("stored lease after matching Release = %d, want 0", got)
	}

	// DMLReservation rejects AcquireTableJobLease with JOB_IN_PROGRESS and jobId.
	resID, _ := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x55})
	setTableDMLReservation(t, metaProc, tblID, catalog.DMLSlotReservation{JobID: resID})
	_, err = coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
	de, ok := errors.AsType[*dberr.Error](err)
	gotJobID, hasJobID := "", false
	if ok {
		gotJobID, hasJobID = de.Value(reasons.MetadataJobId)
	}
	if !ok || de.Reason() != reasons.JobInProgress || !hasJobID || gotJobID != resID.String() {
		t.Fatalf("Acquire with DMLReservation = %v, want JOB_IN_PROGRESS with jobId=%s", err, resID)
	}
}

func TestDropTableReconcilesOrphanLeaseAndReportsSmallestJobID(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TABLE drop_lease_t (id INT64, k INT64, PRIMARY KEY (id))"))
	tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	tenantProc.leases = joblease.NewTracker(e.router.dataShards[0].ID(), false, metaLeaseClient{router: &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: e.query},
		global:      procShard{Shard: e.router.global, proc: e.query},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
	}}, openLeaseView(tenantProc), nil)
	e.query.router = &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: e.query},
		global:      procShard{Shard: e.router.global, proc: e.query},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
	}
	defer func() { e.query.router = e.router }()

	metaProc := e.query
	tblID := tableIDOf(t, metaProc, "drop_lease_t")
	shardID := e.router.dataShards[0].ID()
	coord := NewJobCoordinator(metaProc)

	// Orphan 0x29 lease: CheckCrossTenantDMLSlot and DROP TABLE reconcile once and succeed.
	if _, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID); err != nil {
		t.Fatal(err)
	}
	if err := checkCrossTenantWithRetry(t.Context(), coord, tblID); err != nil {
		t.Fatalf("CheckCrossTenantDMLSlot on orphan lease: %v", err)
	}
	if got := readStoredLease(t, metaProc, tblID, shardID); got != 0 {
		t.Fatalf("orphan lease survived CheckCrossTenantDMLSlot: %d", got)
	}
	if _, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := metaProc.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE drop_lease_t")}, nil, nil); err != nil {
		if de, ok := errors.AsType[*dberr.Error](err); ok {
			t.Fatalf("DROP TABLE on orphan lease failed: %v (cause=%v)", err, de.Unwrap())
		}
		t.Fatalf("DROP TABLE on orphan lease failed: %v", err)
	}

	// Live 0x2a job on tenantProc: CheckCrossTenantDMLSlot and DROP TABLE report
	// JOB_IN_PROGRESS with the smallest holding job ID across 0x2a and PendingDDL.
	e.ddl(step("CREATE TABLE live_lease_t (id INT64, k INT64, PRIMARY KEY (id))"))
	liveTblID := tableIDOf(t, metaProc, "live_lease_t")
	ep, err := coord.AcquireTableJobLease(t.Context(), liveTblID, shardID)
	if err != nil {
		t.Fatal(err)
	}
	tn := keyspace.ForTenant(ids.TenantTypeID(70000), "t1")
	liveJobID, _ := ids.JobIDFromBytes([]byte{0x01, 0x90, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01})
	activeKey, err := keyspace.ActiveDmlJobKey(tn, liveJobID)
	if err != nil {
		t.Fatal(err)
	}
	activeVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            liveJobID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: 70000, ID: "t1", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: ep, CredentialTenantBound: false},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     liveTblID,
			FrozenNow:         1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, tenantProc, logentry.TablePut{Key: activeKey, Value: activeVal})
	_ = startAddIndexForTest(t, metaProc, "live_lease_t", "k")

	for name, opErr := range map[string]error{
		"CheckCrossTenantDMLSlot": checkCrossTenantWithRetry(t.Context(), coord, liveTblID),
		"DROP TABLE": func() error {
			_, _, derr := metaProc.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE live_lease_t")}, nil, nil)
			return derr
		}(),
	} {
		de, ok := errors.AsType[*dberr.Error](opErr)
		gotID, hasID := "", false
		if ok {
			gotID, hasID = de.Value(reasons.MetadataJobId)
		}
		if !ok || de.Reason() != reasons.JobInProgress || !hasID || gotID != liveJobID.String() {
			t.Fatalf("%s = %v, want JOB_IN_PROGRESS with smallest jobId=%s", name, opErr, liveJobID)
		}
	}
}

func TestDropTableCascadePointDeletes0x29AndKillsDMLReservation(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	metaProc := newEnv(t, true).start(t, clk)
	batch(t, metaProc, step("CREATE TABLE casc_t (id INT64, k INT64, PRIMARY KEY (id))"))
	tblID := tableIDOf(t, metaProc, "casc_t")
	coord := NewJobCoordinator(metaProc)

	ep, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
	if err != nil || ep == 0 {
		t.Fatalf("Acquire = (%d, %v)", ep, err)
	}
	dmlID, _ := ids.JobIDFromBytes([]byte{0x01, 0x95, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x10})
	setTableDMLReservation(t, metaProc, tblID, catalog.DMLSlotReservation{JobID: dmlID})
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), dmlID)
	if err != nil {
		t.Fatal(err)
	}
	dmlRec, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            dmlID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     10,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     tblID,
			FrozenNow:         10,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, metaProc, logentry.TablePut{Key: keyspace.JobKey(dmlID), Value: dmlRec}, logentry.TablePut{Key: payloadKey, Value: []byte("raw")})

	// DROP TABLE without CASCADE rejects with JOB_IN_PROGRESS naming dmlID.
	_, _, err = metaProc.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE casc_t")}, nil, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	gotJobID, hasJobID := "", false
	if ok {
		gotJobID, hasJobID = de.Value(reasons.MetadataJobId)
	}
	if !ok || de.Reason() != reasons.JobInProgress || !hasJobID || gotJobID != dmlID.String() {
		t.Fatalf("DROP without CASCADE = %v, want JOB_IN_PROGRESS jobId=%s", err, dmlID)
	}

	// DROP TABLE CASCADE kills dmlID, deletes payload 0x2b(0x01), and deletes 0x29.
	if _, _, err := metaProc.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE casc_t CASCADE")}, nil, nil); err != nil {
		t.Fatalf("DROP CASCADE: %v", err)
	}
	if got := readStoredLease(t, metaProc, tblID, "shard_1"); got != 0 {
		t.Fatalf("0x29 lease survived DROP CASCADE: epoch=%d", got)
	}
	v, err := metaProc.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	if _, found, gerr := v.Get(payloadKey); gerr != nil || found {
		t.Fatalf("0x2b payload survived DROP CASCADE: found=%t err=%v", found, gerr)
	}
	rawJob, found, gerr := v.Get(keyspace.JobKey(dmlID))
	if gerr != nil || !found {
		t.Fatalf("0x06 job record missing after DROP CASCADE: found=%t err=%v", found, gerr)
	}
	rec, err := jobfmt.DecodeJobRecord(rawJob)
	if err != nil || rec.State() != jobfmt.JobStateKilled {
		t.Fatalf("0x06 job state = (%+v, %v), want KILLED", rec, err)
	}
}

func tableIDOf(t *testing.T, p *Processor, name string) ids.ObjectID {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !found {
		t.Fatalf("table %q lookup: found=%t err=%v", name, found, err)
	}
	target, err := catalog.DecodeNameTarget(raw)
	if err != nil {
		t.Fatal(err)
	}
	return target.ID
}

func readStoredLease(t *testing.T, p *Processor, tableID ids.ObjectID, shardID ids.ShardID) ids.LeaseEpoch {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(keyspace.TableJobLeaseKey(tableID, shardID))
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		return 0
	}
	ep, err := keyspace.DecodeTableJobLeaseEpoch(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func setTableDMLReservation(t *testing.T, p *Processor, tableID ids.ObjectID, res catalog.DMLSlotReservation) {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	raw, found, err := v.Get(catalog.DescriptorKey(tableID))
	_ = v.Close()
	if err != nil || !found {
		t.Fatalf("table %d descriptor: found=%t err=%v", tableID, found, err)
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatal(err)
	}
	tbl := desc.(*catalog.Table).Clone()
	tbl.DMLReservation = opt.Some(res)
	enc, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, p, logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: enc})
}

func TestReconcileResetMapsToLeaderUnavailable(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TABLE reset_lease_t (id INT64, PRIMARY KEY (id))"))
	tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	shardID := e.router.dataShards[0].ID()
	router := &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: e.query},
		global:      procShard{Shard: e.router.global, proc: e.query},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
	}
	innerOpen := openLeaseView(tenantProc)
	tenantProc.leases = joblease.NewTracker(shardID, false, metaLeaseClient{router: router}, func(ctx context.Context) (joblease.View, error) {
		ResetTableJobLeases(tenantProc)
		return innerOpen(ctx)
	}, nil)
	e.query.router = router
	defer func() { e.query.router = e.router }()

	tblID := tableIDOf(t, e.query, "reset_lease_t")
	coord := NewJobCoordinator(e.query)
	if _, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID); err != nil {
		t.Fatal(err)
	}
	_, _, err := coord.reconcileLeaseShards(t.Context(), tblID, []ids.ShardID{shardID}, nil, map[leaseTableShard]bool{})
	wantReason(t, "reconcileLeaseShards during tracker reset", err, reasons.LeaderUnavailable)
	_, _, err = e.query.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE reset_lease_t")}, nil, nil)
	wantReason(t, "DROP TABLE during tracker reset", err, reasons.LeaderUnavailable)
}

func TestCheckCrossTenantDMLSlotRecordsSpanAndConflictsWithAcquire(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	metaProc := newEnv(t, true).start(t, clk)
	batch(t, metaProc, step("CREATE TABLE ct_slot_t (id INT64, PRIMARY KEY (id))"))
	tblID := tableIDOf(t, metaProc, "ct_slot_t")
	coord := NewJobCoordinator(metaProc)

	s, err := metaProc.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	tx := metaProc.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := CheckCrossTenantDMLSlot(tx, tblID); err != nil {
		_ = tx.Close()
		t.Fatalf("CheckCrossTenantDMLSlot on free table: %v", err)
	}
	sp := keyspace.TableJobLeaseGroupSpan(tblID)
	hasSpan := false
	for _, r := range tx.Reads() {
		if bytes.Equal(r.Lower, sp.Start) && bytes.Equal(r.Upper, sp.End) {
			hasSpan = true
			break
		}
	}
	if !hasSpan {
		_ = tx.Close()
		t.Fatalf("CheckCrossTenantDMLSlot did not record TableJobLeaseGroupSpan in tx.Reads: %+v", tx.Reads())
	}
	// Concurrent AcquireTableJobLease commits into [sp.Start, sp.End); committing tx must conflict.
	if _, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1"); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	if err := tx.Put(catalog.DescriptorKey(tblID+1000), []byte("reserve")); err != nil {
		_ = tx.Close()
		t.Fatal(err)
	}
	_, err = metaProc.commitCatalog(t.Context(), tx, metaProc.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{})
	if _, ok := errors.AsType[conflictError](err); !ok {
		t.Fatalf("commit after concurrent Acquire = %v, want conflictError", err)
	}
}

func checkCrossTenantWithRetry(ctx context.Context, coord *JobCoordinator, tableID ids.ObjectID) error {
	reconciled := map[leaseTableShard]bool{}
	for {
		s, err := coord.meta.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
		if err != nil {
			return err
		}
		tx := coord.meta.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
		err = CheckCrossTenantDMLSlot(tx, tableID)
		cerr := tx.Close()
		if cerr != nil {
			return errors.Join(err, cerr)
		}
		le, ok := errors.AsType[*CrossTenantDMLSlotError](err)
		if !ok {
			return err
		}
		retry, shardJobs, rerr := coord.reconcileLeaseShards(ctx, le.TableID, le.Shards, le.HolderJobs, reconciled)
		if rerr != nil {
			return rerr
		}
		if retry {
			continue
		}
		return le.WithJobIDs(shardJobs)
	}
}

func commitDirectKV(t *testing.T, p *Processor, puts ...logentry.TablePut) {
	t.Helper()
	s, err := p.snapshot(t.Context(), 0, false)
	if err != nil {
		t.Fatal(err)
	}
	tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	for _, put := range puts {
		if err := tx.Put(put.Key, put.Value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.commitCatalog(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
}
