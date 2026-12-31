package queryprocessor

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func currentCommittedLSN(t *testing.T, l *Processor) logentry.LSN {
	t.Helper()
	lsn, err := l.readLSN(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return lsn
}

func countKeysInSpan(t *testing.T, l *Processor, sp keyspace.Span) int {
	t.Helper()
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	n := 0
	if err := s.Scan(sp.Start, sp.End, func([]byte, []byte) error {
		n++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestOnlineAddUniqueLifecycleBuildAgainRollbackAndSharedDelta(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE users (id INT64, email Nullable(STRING), note STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE dup_t (id INT64, code STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE sh_u (id INT64, code STRING, PRIMARY KEY (id)) SHARED"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO users (id, email, note) VALUES (1, 'a@x', 'n1'), (2, NULL, 'n2'), (3, NULL, 'n3')"),
		step("INSERT INTO dup_t (id, code) VALUES (1, 'dup'), (2, 'ok'), (3, 'dup')"),
		step("INSERT INTO sh_u (id, code) VALUES (1, 's1'), (2, 's2')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. Happy path with DELETE_ONLY -> WRITE_ONLY -> BuildAgain RebuildReads -> backfill (skips same PK) -> finalize.
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE users ADD CONSTRAINT u_email UNIQUE (email)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID(res.JobID)
	job := mustSingleDDLJob(t, coord, jid)
	tblID := job.Spec.TableID

	// During StageDeleteOnly, duplicate insert is allowed (no 0x03 write or check),
	// and deleting that row removes any stale state cleanly.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO users (id, email, note) VALUES (4, 'a@x', 'dup-del-only')"),
		step("DELETE FROM users WHERE id = 4"),
	}, nil, nil); err != nil {
		t.Fatalf("StageDeleteOnly duplicate insert+delete failed: %v", err)
	}

	// Start an interactive tx on StageDeleteOnly that writes duplicate email 'a@x',
	// deliver the StageWriteOnly descriptor update (without putting DescriptorKey in
	// req.Writes, matching catsync on Data Shards), seed L1's ('a@x', 6) entry, and
	// verify BuildAgain's RebuildReads rejects the duplicate with UNIQUE_VIOLATION.
	var promotedDuringTx bool
	var uDelUID catalog.ConstraintID
	for _, u := range mustTable(t, l, "users").Uniques {
		if u.Stage == catalog.StageDeleteOnly {
			uDelUID = u.ID
		}
	}
	if uDelUID == 0 {
		t.Fatal("missing StageDeleteOnly unique on users")
	}
	txErr := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("INSERT INTO users (id, email, note) VALUES (5, 'a@x', 'cross-stage')")); err != nil {
			return Rollback, err
		}
		woDef, perr := catalog.PromoteToWriteOnly(mustTable(t, l, "users"), jid)
		if perr != nil {
			return Rollback, perr
		}
		dupKey, kerr := tablekey.UniqueEntryKey(tblID, uDelUID, keyspace.NoTenant(),
			[]tablekey.EntryValue{tablekey.EntryOf(tablekey.String("a@x"), false)},
			[]tablekey.Value{tablekey.Int64(6)})
		if kerr != nil {
			return Rollback, kerr
		}
		qpCommitRaw(t, l, commitrequest.Request{
			Snapshot: currentCommittedLSN(t, l),
			Writes:   []commitrequest.Range{commitrequest.Point(dupKey)},
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: qpMustEncodeDesc(t, woDef)},
				logentry.TablePut{Key: dupKey, Value: nil},
			},
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
		promotedDuringTx = true
		return Commit, nil
	})
	if !promotedDuringTx {
		t.Fatal("failed to promote job during cross-stage tx")
	}
	wantReason(t, "cross-stage BuildAgain duplicate", txErr, reasons.UniqueViolation)

	// Clean up the raw seeded ('a@x', 6) entry and verify StageWriteOnly foreground enforcement.
	dupSeedKey, _ := tablekey.UniqueEntryKey(tblID, uDelUID, keyspace.NoTenant(),
		[]tablekey.EntryValue{tablekey.EntryOf(tablekey.String("a@x"), false)},
		[]tablekey.Value{tablekey.Int64(6)})
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:  currentCommittedLSN(t, l),
		Writes:    []commitrequest.Range{commitrequest.Point(dupSeedKey)},
		Mutations: []logentry.Mutation{logentry.TableDelete{Key: dupSeedKey}},
	})
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO users (id, email, note) VALUES (7, 'b@x', 'wo-new')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Concurrent StageWriteOnly duplicate against row 7 fails immediately with UNIQUE_VIOLATION.
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO users (id, email, note) VALUES (8, 'b@x', 'wo-dup')"),
	}, nil, nil)
	wantReason(t, "StageWriteOnly duplicate insert", err, reasons.UniqueViolation)

	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%+v, %v), want 1", tasks, err)
	}
	uTarget, ok := tasks[0].Target.(BackfillUniqueTarget)
	if !ok {
		t.Fatalf("target = %T, want BackfillUniqueTarget", tasks[0].Target)
	}
	out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	adv, ok := out.(ChunkAdvanced)
	if !ok || !adv.Done || adv.ProcessedRows != 4 {
		t.Fatalf("unique backfill outcome = %T (%+v), want ChunkAdvanced{ProcessedRows:4, Done:true}", out, out)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid, tblID, adv.ProcessedRows); err != nil {
		t.Fatal(err)
	}
	uSpan, _ := tablekey.UniqueEntrySpan(tblID, uTarget.ConstraintID, keyspace.AllTenants())
	if n := countKeysInSpan(t, l, uSpan); n != 4 {
		t.Fatalf("public unique entries = %d, want 4 (including 2 NULL rows)", n)
	}
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO users (id, email, note) VALUES (9, 'a@x', 'post-pub-dup')"),
	}, nil, nil)
	wantReason(t, "post-finalize duplicate insert", err, reasons.UniqueViolation)

	// 2. Duplicate pre-existing rows abort with UNIQUE_VIOLATION and DroppedSpans removes partial 0x03 entries.
	resDup, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE dup_t ADD CONSTRAINT u_code UNIQUE (code)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidDup, _ := ids.ParseJobID(resDup.JobID)
	jobDup := mustSingleDDLJob(t, coord, jidDup)
	if _, err := coord.PromoteDDLJob(t.Context(), jidDup, jobDup.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksDup, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksDup) != 1 {
		t.Fatalf("tasksDup = (%+v, %v), want 1", tasksDup, err)
	}
	dupUID := tasksDup[0].Target.(BackfillUniqueTarget).ConstraintID

	// Process 1 row in chunk 1 so partial 0x03 entry is persisted before row 3 collides.
	outDup1, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksDup[0], jobDup.Record.Owner, 1, false)
	if err != nil || !isChunkType[ChunkAdvanced](outDup1) {
		t.Fatalf("dup chunk 1 = (%T, %v), want ChunkAdvanced", outDup1, err)
	}
	dupSpan, _ := tablekey.UniqueEntrySpan(jobDup.Spec.TableID, dupUID, keyspace.AllTenants())
	if n := countKeysInSpan(t, l, dupSpan); n != 1 {
		t.Fatalf("partial dup unique entries before failure = %d, want 1", n)
	}
	outDup2, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksDup[0], jobDup.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	cf, ok := outDup2.(ChunkFailed)
	if !ok || cf.Reason != reasons.UniqueViolation {
		t.Fatalf("dup chunk 2 = %T (%+v), want ChunkFailed{UNIQUE_VIOLATION}", outDup2, outDup2)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidDup, jobDup.Spec.TableID, cf.Reason, cf.Message); err != nil {
		t.Fatal(err)
	}
	if n := countKeysInSpan(t, l, dupSpan); n != 0 {
		t.Fatalf("dup rollback left %d orphan 0x03 entries, want 0", n)
	}
	dupAfter := mustTable(t, l, "dup_t")
	if len(dupAfter.Uniques) != 0 || len(dupAfter.PendingDDL) != 0 {
		t.Fatalf("dup_t after rollback has uniques=%+v pending=%+v, want empty", dupAfter.Uniques, dupAfter.PendingDDL)
	}
	failedRec := mustSingleDDLJob(t, coord, jidDup).Record
	stFail, ok := failedRec.Status.(jobfmt.StatusFailed)
	if !ok || stFail.Failure.Reason != reasons.UniqueViolation {
		t.Fatalf("dup job status = %+v, want FAILED(UNIQUE_VIOLATION)", failedRec.Status)
	}

	// 3. SHARED table ADD CONSTRAINT UNIQUE counts 0x03 bytes in SharedDataDelta.
	resSh, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_u ADD CONSTRAINT u_sh_code UNIQUE (code)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidSh, _ := ids.ParseJobID(resSh.JobID)
	jobSh := mustSingleDDLJob(t, coord, jidSh)
	if _, err := coord.PromoteDDLJob(t.Context(), jidSh, jobSh.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksSh, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksSh) != 1 {
		t.Fatalf("tasksSh = (%+v, %v), want 1", tasksSh, err)
	}
	var gotDelta atomic.Int64
	origAdj := l.adj
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			gotDelta.Store(req.SharedDataDelta)
			return origAdj.Commit(ctx, req)
		},
	}
	outSh, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksSh[0], jobSh.Record.Owner, 1024, false)
	l.adj = origAdj
	if err != nil || !isChunkType[ChunkAdvanced](outSh) {
		t.Fatalf("SHARED unique backfill = (%T, %v), want ChunkAdvanced", outSh, err)
	}
	if gotDelta.Load() <= 0 {
		t.Fatalf("SHARED unique backfill SharedDataDelta = %d, want > 0", gotDelta.Load())
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidSh, jobSh.Spec.TableID, outSh.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
}

func TestOnlineRebuildIndexSharedAndRebuildConstraintPeerRepoint(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE sh_ix (id INT64, k INT64, PRIMARY KEY (id), INDEX (k)) SHARED"),
		step("CREATE TABLE parent (id INT64, code STRING, self_code Nullable(STRING), note STRING, PRIMARY KEY (id), CONSTRAINT u_code UNIQUE (code), INDEX (self_code), LINK self_l (self_code) TO parent (code) ENFORCED)"),
		step("CREATE TABLE child_t (id INT64, pcode STRING, PRIMARY KEY (id), INDEX (pcode), LINK p_t (pcode) TO parent (code) ENFORCED)"),
		step("CREATE STREAM child_s (pcode STRING, LINK p_s (pcode) TO parent (code))"),
		step("CREATE QUEUE child_q (pcode STRING, LINK p_q (pcode) TO parent (code))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO sh_ix (id, k) VALUES (1, 10), (2, 20)"),
		step("INSERT INTO parent (id, code, self_code, note) VALUES (1, 'c1', NULL, 'n1'), (2, 'c2', 'c1', 'n2')"),
		step("INSERT INTO child_t (id, pcode) VALUES (1, 'c1')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. SHARED REBUILD INDEX allocates rowID==0 (via BackfillWrites) and restores missing 0x19 RowIdMapKey.
	shBefore := mustTable(t, l, "sh_ix")
	oldIxID := shBefore.Indexes[0].ID
	// Delete row 1's 0x19 RowIdMapKey to exercise residual rowID!=0 restoration.
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	ct := codec.Prepare(catalog.TableRef{Def: shBefore, Name: "public.sh_ix"})
	var row1ID ids.RowID
	rowSpan := catalog.RowSpan(shBefore.ID)
	if err := s.Scan(rowSpan.Start, rowSpan.End, func(k, v []byte) error {
		st, derr := ct.DecodeStored(k, v)
		if derr == nil && st.RowID() != 0 && row1ID == 0 {
			row1ID = st.RowID()
		}
		return derr
	}); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	_ = s.Close()
	if row1ID == 0 {
		t.Fatal("expected row1ID != 0 on indexed SHARED table")
	}
	mapKey1, _ := tablekey.RowIdMapKey(shBefore.ID, keyspace.NoTenant(), row1ID)
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	txDelMap := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := txDelMap.Delete(mapKey1); err != nil {
		t.Fatal(err)
	}
	if _, err := l.commitCatalog(t.Context(), txDelMap, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}

	resIx, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_ix REBUILD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidIx, _ := ids.ParseJobID(resIx.JobID)
	jobIx := mustSingleDDLJob(t, coord, jidIx)
	if _, err := coord.PromoteDDLJob(t.Context(), jidIx, jobIx.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksIx, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksIx) != 1 {
		t.Fatalf("tasksIx = (%+v, %v), want 1", tasksIx, err)
	}
	shadowIxID := tasksIx[0].Target.(BackfillIndexTarget).IndexID
	if shadowIxID <= oldIxID {
		t.Fatalf("shadowIxID = %d, want > oldIxID %d", shadowIxID, oldIxID)
	}
	outIx, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksIx[0], jobIx.Record.Owner, 1024, false)
	if err != nil || !isChunkType[ChunkAdvanced](outIx) {
		t.Fatalf("REBUILD INDEX chunk = (%T, %v), want ChunkAdvanced", outIx, err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidIx, jobIx.Spec.TableID, outIx.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
	oldIxSpan, _ := tablekey.IndexEntrySpan(shBefore.ID, oldIxID, keyspace.AllTenants())
	shadowIxSpan, _ := tablekey.IndexEntrySpan(shBefore.ID, shadowIxID, keyspace.AllTenants())
	if n := countKeysInSpan(t, l, oldIxSpan); n != 0 {
		t.Fatalf("REBUILD INDEX finalize left %d old index keys, want 0", n)
	}
	if n := countKeysInSpan(t, l, shadowIxSpan); n == 0 {
		t.Fatal("REBUILD INDEX finalize has 0 shadow index keys")
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	_, hasMap1, _ := s.Get(mapKey1)
	_ = s.Close()
	if !hasMap1 {
		t.Fatalf("REBUILD INDEX did not restore missing 0x19 RowIdMapKey for rowID %d", row1ID)
	}

	// 2. REBUILD CONSTRAINT re-points self-link, child *Table, *Stream, and *Queue atomically
	// and drops old unique span: non-reading old-version transactions succeed across the swap,
	// while writing transactions reading the dropped old unique span conflict (TX_CONFLICT;
	// batch ExecuteTx retries automatically and succeeds).
	pBefore := mustTable(t, l, "parent")
	oldUID := pBefore.Uniques[0].ID
	resU, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE parent REBUILD CONSTRAINT u_code",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidU, _ := ids.ParseJobID(resU.JobID)
	jobU := mustSingleDDLJob(t, coord, jidU)
	if _, err := coord.PromoteDDLJob(t.Context(), jidU, jobU.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksU, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksU) != 1 {
		t.Fatalf("tasksU = (%+v, %v), want 1", tasksU, err)
	}
	shadowUID := tasksU[0].Target.(BackfillUniqueTarget).ConstraintID
	if shadowUID <= oldUID {
		t.Fatalf("shadowUID = %d, want > oldUID %d", shadowUID, oldUID)
	}
	outU, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksU[0], jobU.Record.Owner, 1024, false)
	if err != nil || !isChunkType[ChunkAdvanced](outU) {
		t.Fatalf("REBUILD CONSTRAINT chunk = (%T, %v), want ChunkAdvanced", outU, err)
	}

	// Build the swap mutations (matching catsync, where DescriptorKey TablePut is
	// omitted from req.Writes while DroppedSpans TableDeleteRange IS in req.Writes)
	// and snapshot the old unique entries so we can restore them between sub-checks.
	pPreSwap := mustTable(t, l, "parent")
	sSwap, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	txSwap := l.newTxWithShared(sSwap, nil, newRequest(t.Context(), tenant.Key{}))
	peerIDs, err := catalog.OnlineDDLPeerIDs(pPreSwap, jidU)
	if err != nil {
		t.Fatal(err)
	}
	var swapPeers []catalog.Descriptor
	for _, id := range peerIDs {
		d, found, err := catalog.Get(func(k []byte) ([]byte, bool, error) { return txSwap.Get(nil, k) }).Descriptor(id)
		if err != nil || !found {
			t.Fatalf("peer %d = (%v, %v), want a descriptor", id, found, err)
		}
		swapPeers = append(swapPeers, d)
	}
	_ = txSwap.Close()
	pSwapped, updatedSwapPeers, err := catalog.FinalizeOnlineDDL(pPreSwap, jidU, swapPeers)
	if err != nil {
		t.Fatal(err)
	}
	swapSpans, err := catalog.DroppedSpans(pPreSwap, pSwapped)
	if err != nil {
		t.Fatal(err)
	}
	type savedKV struct{ key, val []byte }
	var savedOldEntries []savedKV
	sOld, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, sp := range swapSpans {
		if err := sOld.Scan(sp.Start, sp.End, func(k, v []byte) error {
			savedOldEntries = append(savedOldEntries, savedKV{key: append([]byte(nil), k...), val: append([]byte(nil), v...)})
			return nil
		}); err != nil {
			_ = sOld.Close()
			t.Fatal(err)
		}
	}
	_ = sOld.Close()
	swapMuts := []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(pBefore.ID), Value: qpMustEncodeDesc(t, pSwapped)}}
	var swapWrites []commitrequest.Range
	for _, peer := range updatedSwapPeers {
		enc, perr := catalog.EncodeDescriptor(peer)
		if perr != nil {
			t.Fatal(perr)
		}
		swapMuts = append(swapMuts, logentry.TablePut{Key: catalog.DescriptorKey(peer.Object().ID), Value: enc})
	}
	for _, sp := range swapSpans {
		swapWrites = append(swapWrites, commitrequest.Range{Lower: sp.Start, Upper: sp.End})
		swapMuts = append(swapMuts, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})
	}
	restorePreSwap := func() {
		restoreMuts := []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(pBefore.ID), Value: qpMustEncodeDesc(t, pPreSwap)}}
		for _, peer := range swapPeers {
			enc, perr := catalog.EncodeDescriptor(peer)
			if perr != nil {
				t.Fatal(perr)
			}
			restoreMuts = append(restoreMuts, logentry.TablePut{Key: catalog.DescriptorKey(peer.Object().ID), Value: enc})
		}
		for _, kv := range savedOldEntries {
			restoreMuts = append(restoreMuts, logentry.TablePut{Key: kv.key, Value: kv.val})
		}
		qpCommitRaw(t, l, commitrequest.Request{
			Snapshot:      currentCommittedLSN(t, l),
			Mutations:     restoreMuts,
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
	}

	// (a) Non-reading interactive PK UPDATE succeeds across the swap via BuildAgain.
	if err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("UPDATE parent SET note = 'across-swap' WHERE id = 2")); err != nil {
			return Rollback, err
		}
		qpCommitRaw(t, l, commitrequest.Request{
			Snapshot:      currentCommittedLSN(t, l),
			Writes:        swapWrites,
			Mutations:     swapMuts,
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
		return Commit, nil
	}); err != nil {
		t.Fatalf("interactive parent PK UPDATE across REBUILD CONSTRAINT swap failed: %v", err)
	}

	// (b) Interactive UPDATE reading the dropped old unique span returns TX_CONFLICT.
	restorePreSwap()
	readConflictErr := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("UPDATE parent SET note = 'read-old-unique' WHERE code = 'c2'")); err != nil {
			return Rollback, err
		}
		qpCommitRaw(t, l, commitrequest.Request{
			Snapshot:      currentCommittedLSN(t, l),
			Writes:        swapWrites,
			Mutations:     swapMuts,
			CatalogChange: opt.Some(commitrequest.CatalogChange{}),
		})
		return Commit, nil
	})
	wantReason(t, "interactive UPDATE reading old unique span across swap", readConflictErr, reasons.TxConflict)

	// (c) Batch ExecuteTx reading the dropped old unique span retries automatically across the swap and succeeds.
	restorePreSwap()
	swapSnap := currentCommittedLSN(t, l)
	swapView, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	swapBaseCat := ids.CatalogVersion(swapView.CatalogVersion())
	_ = swapView.Close()
	var injectedSwap atomic.Bool
	origAdj := l.adj
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if injectedSwap.CompareAndSwap(false, true) {
				ans, serr := origAdj.Commit(ctx, commitrequest.Request{
					Snapshot:           swapSnap,
					BaseCatalogVersion: swapBaseCat,
					Writes:             swapWrites,
					Mutations:          swapMuts,
					CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
				})
				if serr != nil || ans.Kind != commitrequest.Committed {
					return commitrequest.Answer{}, fmt.Errorf("inject swap commit = (%+v, %w), want Committed", ans, serr)
				}
				if werr := l.waitApplied(ctx, ans.LSN); werr != nil {
					return commitrequest.Answer{}, werr
				}
			}
			return origAdj.Commit(ctx, req)
		},
	}
	batchRes, batchErr := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE parent SET note = 'batch-across-swap' WHERE code = 'c2' RETURNING note"),
	}, nil, nil)
	l.adj = origAdj
	if batchErr != nil {
		t.Fatalf("ExecuteTx across REBUILD CONSTRAINT swap failed: %v", batchErr)
	}
	if !injectedSwap.Load() {
		t.Fatal("ExecuteTx test did not inject the swap commit")
	}
	if len(batchRes) != 1 || len(batchRes[0].Rows) != 1 || batchRes[0].Rows[0][0].AsString() != "batch-across-swap" {
		t.Fatalf("ExecuteTx result = %+v, want row ['batch-across-swap']", batchRes)
	}

	// Restore pPreSwap so FinalizeDDLJob itself also runs end-to-end below.
	restorePreSwap()
	if _, err := coord.FinalizeDDLJob(t.Context(), jidU, jobU.Spec.TableID, outU.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// Verify old unique span was dropped and shadow span holds both rows.
	oldUSpan, _ := tablekey.UniqueEntrySpan(pBefore.ID, oldUID, keyspace.AllTenants())
	shadowUSpan, _ := tablekey.UniqueEntrySpan(pBefore.ID, shadowUID, keyspace.AllTenants())
	if n := countKeysInSpan(t, l, oldUSpan); n != 0 {
		t.Fatalf("REBUILD CONSTRAINT finalize left %d old unique entries, want 0", n)
	}
	if n := countKeysInSpan(t, l, shadowUSpan); n != 2 {
		t.Fatalf("REBUILD CONSTRAINT finalize has %d shadow unique entries, want 2", n)
	}

	// Verify parent, self-link, child *Table, *Stream, and *Queue all point to shadowUID.
	s, err = l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	catReader := s.Catalog().Reader(s.Get)
	pAfter := mustTable(t, l, "parent")
	if len(pAfter.Uniques) != 1 || pAfter.Uniques[0].ID != shadowUID || pAfter.Uniques[0].Stage != catalog.StagePublic {
		_ = s.Close()
		t.Fatalf("parent.Uniques after finalize = %+v, want single StagePublic id=%d", pAfter.Uniques, shadowUID)
	}
	for _, in := range pAfter.IncomingTableLinks {
		if in.TargetUnique != shadowUID {
			_ = s.Close()
			t.Fatalf("parent incoming link %+v TargetUnique = %d, want %d", in, in.TargetUnique, shadowUID)
		}
		d, found, derr := catReader.Descriptor(in.Table)
		if derr != nil || !found {
			_ = s.Close()
			t.Fatalf("peer %d load failed: found=%v err=%v", in.Table, found, derr)
		}
		cs, ok := catalog.ColumnSchemaOf(d)
		if !ok {
			_ = s.Close()
			t.Fatalf("peer %d has no ColumnSchema", in.Table)
		}
		li := slices.IndexFunc(cs.Links, func(lk catalog.Link) bool { return lk.ID == in.Link })
		if li < 0 || cs.Links[li].TargetUnique != shadowUID {
			_ = s.Close()
			t.Fatalf("peer %d link %d TargetUnique != %d (%+v)", in.Table, in.Link, shadowUID, cs.Links)
		}
	}
	_ = s.Close()

	// ENFORCED link checks still work after the swap.
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("DELETE FROM parent WHERE id = 1")}, nil, nil)
	wantReason(t, "DELETE referenced parent after REBUILD CONSTRAINT", err, reasons.DependentsExist)

	// 3. KILL JOB on REBUILD CONSTRAINT removes shadow span and leaves oldUID intact on parent & peers.
	resKill, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE parent REBUILD CONSTRAINT u_code",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidKill, _ := ids.ParseJobID(resKill.JobID)
	jobKill := mustSingleDDLJob(t, coord, jidKill)
	if _, err := coord.PromoteDDLJob(t.Context(), jidKill, jobKill.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksKill, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	killedShadowID := tasksKill[0].Target.(BackfillUniqueTarget).ConstraintID
	if _, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksKill[0], jobKill.Record.Owner, 1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", resKill.JobID), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	killedSpan, _ := tablekey.UniqueEntrySpan(pAfter.ID, killedShadowID, keyspace.AllTenants())
	if n := countKeysInSpan(t, l, killedSpan); n != 0 {
		t.Fatalf("KILL JOB left %d shadow unique entries, want 0", n)
	}
	pKilled := mustTable(t, l, "parent")
	if len(pKilled.Uniques) != 1 || pKilled.Uniques[0].ID != shadowUID || len(pKilled.PendingDDL) != 0 {
		t.Fatalf("parent after KILL JOB = uniques %+v pending %+v, want only %d", pKilled.Uniques, pKilled.PendingDDL, shadowUID)
	}

	// 4. loadOnlineDDLPeersInTx fails closed when a peer descriptor is missing.
	resMiss, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE parent REBUILD CONSTRAINT u_code",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidMiss, _ := ids.ParseJobID(resMiss.JobID)
	jobMiss := mustSingleDDLJob(t, coord, jidMiss)
	if _, err := coord.PromoteDDLJob(t.Context(), jidMiss, jobMiss.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	var peerToDrop catalog.ObjectID
	for _, in := range mustTable(t, l, "parent").IncomingTableLinks {
		if in.ChildKind == catalog.KindQueue {
			peerToDrop = in.Table
		}
	}
	if peerToDrop == 0 {
		t.Fatal("missing queue peer on parent")
	}
	s, _ = l.confirmedSnapshot(t.Context(), 0)
	txDropPeer := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := txDropPeer.Delete(catalog.DescriptorKey(peerToDrop)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.commitCatalog(t.Context(), txDropPeer, l.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
	_, err = coord.FinalizeDDLJob(t.Context(), jidMiss, jobMiss.Spec.TableID, 2)
	wantReason(t, "FinalizeDDLJob with missing peer", err, reasons.Internal)
	_, err = coord.FailDDLJob(t.Context(), jidMiss, jobMiss.Spec.TableID, reasons.InvalidValue, "abort")
	wantReason(t, "FailDDLJob with missing peer", err, reasons.Internal)
}

func TestOversizeKeyDeletesAndUpdatesAcrossOnlineStages(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE ov_u (id INT64, big STRING, note STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE ov_idx (id INT64, big STRING, note STRING, PRIMARY KEY (id))"),
	)
	big1 := strings.Repeat("a", 5000)
	big2 := strings.Repeat("b", 5000)
	big3 := strings.Repeat("c", 5000)
	big4 := strings.Repeat("d", 5000)
	big5 := strings.Repeat("e", 5000)
	big6 := strings.Repeat("f", 5000)
	execSQL := func(sql string) {
		t.Helper()
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step(sql)}, nil, nil); err != nil {
			t.Fatalf("%s failed: %v", sql, err)
		}
	}
	execSQL(fmt.Sprintf("INSERT INTO ov_u (id, big, note) VALUES (1, '%s', 'n1'), (2, '%s', 'n2'), (3, '%s', 'n3'), (4, '%s', 'n4'), (5, '%s', 'n5'), (6, '%s', 'n6')", big1, big2, big3, big4, big5, big6))
	execSQL(fmt.Sprintf("INSERT INTO ov_idx (id, big, note) VALUES (1, '%s', 'n1'), (2, '%s', 'n2'), (3, '%s', 'n3'), (4, '%s', 'n4'), (5, '%s', 'n5'), (6, '%s', 'n6')", big1, big2, big3, big4, big5, big6))

	coord := NewJobCoordinator(l)
	for _, tc := range []struct {
		name  string
		table string
		sql   string
	}{
		{name: "unique", table: "ov_u", sql: "START JOB ALTER TABLE ov_u ADD CONSTRAINT u_big UNIQUE (big)"},
		{name: "index", table: "ov_idx", sql: "START JOB ALTER TABLE ov_idx ADD INDEX (big)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: tc.sql, Cap: internalcap.MintLoopbackJob()}, nil)
			if err != nil {
				t.Fatal(err)
			}
			jid, _ := ids.ParseJobID(res.JobID)
			job := mustSingleDDLJob(t, coord, jid)

			// StageDeleteOnly: unrelated UPDATE, indexed/unique column UPDATE, and DELETE.
			execSQL(fmt.Sprintf("UPDATE %s SET note = 'do-note' WHERE id = 1", tc.table))
			execSQL(fmt.Sprintf("UPDATE %s SET big = 'small-do' WHERE id = 2", tc.table))
			execSQL(fmt.Sprintf("DELETE FROM %s WHERE id = 3", tc.table))

			if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
				t.Fatal(err)
			}

			// StageWriteOnly: unrelated UPDATE, indexed/unique column UPDATE, and DELETE.
			execSQL(fmt.Sprintf("UPDATE %s SET note = 'wo-note' WHERE id = 4", tc.table))
			execSQL(fmt.Sprintf("UPDATE %s SET big = 'small-wo' WHERE id = 5", tc.table))
			execSQL(fmt.Sprintf("DELETE FROM %s WHERE id = 6", tc.table))
		})
	}
}

func TestFailDDLJobRespectsPausedState(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE p_job (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE p_hdr (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE p_rec (id INT64, k INT64, PRIMARY KEY (id))"),
	)
	coord := NewJobCoordinator(l)

	// 1. Job paused via PAUSE JOB (both Meta record and PendingDDL header paused).
	res1, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE p_job ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid1, _ := ids.ParseJobID(res1.JobID)
	job1 := mustSingleDDLJob(t, coord, jid1)
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", res1.JobID), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	got1, err := coord.FailDDLJob(t.Context(), jid1, job1.Spec.TableID, reasons.InvalidValue, "late failure")
	if err != nil {
		t.Fatal(err)
	}
	if !got1.Paused || got1.Done {
		t.Fatalf("FailDDLJob on PAUSED job = %+v, want Paused=true Done=false", got1)
	}
	if st := mustSingleDDLJob(t, coord, jid1).Record.State(); st != jobfmt.JobStatePaused {
		t.Fatalf("job state after FailDDLJob on PAUSED job = %s, want PAUSED", st)
	}
	if len(mustTable(t, l, "p_job").PendingDDL) != 1 {
		t.Fatal("FailDDLJob cleared PendingDDL on PAUSED job")
	}

	// 2. Meta record still RUNNING while PendingDDL header has Paused=true.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE p_hdr ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid2, _ := ids.ParseJobID(res2.JobID)
	job2 := mustSingleDDLJob(t, coord, jid2)
	pausedHdrTbl, err := catalog.SetPendingDDLPaused(mustTable(t, l, "p_hdr"), jid2, true)
	if err != nil {
		t.Fatal(err)
	}
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:      currentCommittedLSN(t, l),
		Writes:        []commitrequest.Range{commitrequest.Point(catalog.DescriptorKey(job2.Spec.TableID))},
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(job2.Spec.TableID), Value: qpMustEncodeDesc(t, pausedHdrTbl)}},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})
	got2, err := coord.FailDDLJob(t.Context(), jid2, job2.Spec.TableID, reasons.InvalidValue, "late failure")
	if err != nil {
		t.Fatal(err)
	}
	if !got2.Paused || got2.Done {
		t.Fatalf("FailDDLJob with paused header = %+v, want Paused=true Done=false", got2)
	}
	if st := mustSingleDDLJob(t, coord, jid2).Record.State(); st != jobfmt.JobStateRunning {
		t.Fatalf("job state after FailDDLJob with paused header = %s, want RUNNING", st)
	}
	if len(mustTable(t, l, "p_hdr").PendingDDL) != 1 {
		t.Fatal("FailDDLJob cleared PendingDDL when header was paused")
	}

	// 3. Meta record PAUSED while PendingDDL header has Paused=false.
	res3, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE p_rec ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid3, _ := ids.ParseJobID(res3.JobID)
	job3 := mustSingleDDLJob(t, coord, jid3)
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("PAUSE JOB '%s'", res3.JobID), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	runningHdrTbl, err := catalog.SetPendingDDLPaused(mustTable(t, l, "p_rec"), jid3, false)
	if err != nil {
		t.Fatal(err)
	}
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:      currentCommittedLSN(t, l),
		Writes:        []commitrequest.Range{commitrequest.Point(catalog.DescriptorKey(job3.Spec.TableID))},
		Mutations:     []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(job3.Spec.TableID), Value: qpMustEncodeDesc(t, runningHdrTbl)}},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})
	got3, err := coord.FailDDLJob(t.Context(), jid3, job3.Spec.TableID, reasons.InvalidValue, "late failure")
	if err != nil {
		t.Fatal(err)
	}
	if !got3.Paused || got3.Done {
		t.Fatalf("FailDDLJob with paused record only = %+v, want Paused=true Done=false", got3)
	}
	if st := mustSingleDDLJob(t, coord, jid3).Record.State(); st != jobfmt.JobStatePaused {
		t.Fatalf("job state after FailDDLJob with paused record only = %s, want PAUSED", st)
	}
	if len(mustTable(t, l, "p_rec").PendingDDL) != 1 {
		t.Fatal("FailDDLJob cleared PendingDDL when record was paused")
	}
}

func TestFailDDLJobAddLinkRemovesParentIncomingLink(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE lnk_parent (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE lnk_child (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))"),
	)
	parent := mustTable(t, l, "lnk_parent")
	child := mustTable(t, l, "lnk_child")
	jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000901")
	if err != nil {
		t.Fatal(err)
	}
	childStaged, err := catalog.BeginOnlineDDL(child, jid, catalog.StartAddLink{
		Link: catalog.Link{
			Name:         "p_link",
			Columns:      []catalog.ColumnID{2},
			TargetTable:  parent.ID,
			TargetSchema: "public",
			TargetName:   "lnk_parent",
			Enforced:     true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	linkID := childStaged.Links[0].ID
	parentStaged := parent.Clone()
	parentStaged.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind:    catalog.KindTable,
		Table:        child.ID,
		Link:         linkID,
		TableName:    "public.lnk_child",
		LinkName:     "p_link",
		Enforced:     true,
		TargetUnique: 0,
		Stage:        catalog.StageWriteOnly,
	})
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot: currentCommittedLSN(t, l),
		Writes: []commitrequest.Range{
			commitrequest.Point(catalog.DescriptorKey(child.ID)),
			commitrequest.Point(catalog.DescriptorKey(parent.ID)),
		},
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(child.ID), Value: qpMustEncodeDesc(t, childStaged)},
			logentry.TablePut{Key: catalog.DescriptorKey(parent.ID), Value: qpMustEncodeDesc(t, parentStaged)},
		},
		CatalogChange: opt.Some(commitrequest.CatalogChange{}),
	})
	putDirectJob(t, l, jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE lnk_child ADD LINK p_link (pid) TO lnk_parent ENFORCED",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     0,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: child.ID, CatalogVersion: 1},
	})

	coord := NewJobCoordinator(l)
	if _, err := coord.FailDDLJob(t.Context(), jid, child.ID, reasons.ReferenceViolation, "missing parent"); err != nil {
		t.Fatalf("FailDDLJob(ADD LINK) = %v", err)
	}
	if got := mustTable(t, l, "lnk_parent").IncomingTableLinks; len(got) != 0 {
		t.Fatalf("parent IncomingTableLinks after abort = %+v, want empty", got)
	}
	childAfter := mustTable(t, l, "lnk_child")
	if len(childAfter.Links) != 0 || len(childAfter.PendingDDL) != 0 {
		t.Fatalf("child after abort = links %+v pending %+v, want empty", childAfter.Links, childAfter.PendingDDL)
	}
}
