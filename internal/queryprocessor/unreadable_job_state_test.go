package queryprocessor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestDecodeBoundariesWrapUnreadableJobStateError(t *testing.T) {
	t.Run("corrupt_0x06_key_and_value_in_ListActiveMetaDDLJobs_and_SweepOrphanProgress", func(t *testing.T) {
		jid := parseJobIDTest(t, "01950000-0000-7000-8000-000000000001")

		// Corrupt 0x06 value names JobID, keyspace kind, and shard.
		lVal := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		coordVal := NewJobCoordinator(lVal)
		commitDirectKV(t, lVal, logentry.TablePut{Key: keyspace.JobKey(jid), Value: []byte{0xff, 0x01}})
		_, err := coordVal.ListActiveMetaDDLJobs(t.Context())
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok {
			t.Fatalf("ListActiveMetaDDLJobs(corrupt 0x06 value) = %T (%v), want *UnreadableJobStateError", err, err)
		}
		if !strings.Contains(ue.Error(), jid.String()) || !strings.Contains(ue.Error(), "job") {
			t.Fatalf("error = %q, want job ID %s and keyspace kind", ue.Error(), jid)
		}
		if _, err := coordVal.SweepOrphanProgress(t.Context(), shardmap.GlobalID); !isUnreadable(err) {
			t.Fatalf("SweepOrphanProgress(corrupt 0x06 value) = %T (%v), want *UnreadableJobStateError", err, err)
		}

		// Corrupt 0x06 key reports shard ID and keyspace kind.
		lKey := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		coordKey := NewJobCoordinator(lKey)
		badKey := append(keyspace.JobKey(jid), 0x99)
		commitDirectKV(t, lKey, logentry.TablePut{Key: badKey, Value: []byte{0x01}})
		_, err = coordKey.ListActiveMetaDDLJobs(t.Context())
		ue, ok = errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "meta") || !strings.Contains(ue.Error(), "job") {
			t.Fatalf("ListActiveMetaDDLJobs(corrupt 0x06 key) = %T (%v), want *UnreadableJobStateError naming meta and job", err, err)
		}
	})

	t.Run("corrupt_0x27_key_and_value", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		coord := NewJobCoordinator(l)
		jid := parseJobIDTest(t, "01950000-0000-7000-8000-000000000002")

		// Corrupt 0x27 value names JobID.
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: []byte{0xff}})
		_, _, err := coord.ReadShardProgress(t.Context(), shardmap.GlobalID, 0, jid)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), jid.String()) {
			t.Fatalf("ReadShardProgress(corrupt 0x27 value) = %T (%v), want *UnreadableJobStateError naming %s", err, err, jid)
		}

		// Corrupt 0x27 key in SweepOrphanProgress reports shard and keyspace kind.
		badProgKey := append([]byte(nil), keys.JobProgress.Tag()...)
		badProgKey = append(badProgKey, 0x01, 0x02)
		commitDirectKV(t, l, logentry.TablePut{Key: badProgKey, Value: []byte{0x01}})
		_, err = coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
		ue, ok = errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "global") {
			t.Fatalf("SweepOrphanProgress(corrupt 0x27 key) = %T (%v), want *UnreadableJobStateError naming global", err, err)
		}
	})

	t.Run("corrupt_0x2a_key_and_value_in_ListShardActiveDMLJobs", func(t *testing.T) {
		jid := parseJobIDTest(t, "01950000-0000-7000-8000-000000000003")
		activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		lVal := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		coordVal := NewJobCoordinator(lVal)
		commitDirectKV(t, lVal, logentry.TablePut{Key: activeKey, Value: []byte{0xff}})
		_, err = coordVal.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), jid.String()) {
			t.Fatalf("ListShardActiveDMLJobs(corrupt value) = %T (%v), want *UnreadableJobStateError naming %s", err, err, jid)
		}

		lKey := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		coordKey := NewJobCoordinator(lKey)
		badKey := append(activeKey, 0xaa)
		commitDirectKV(t, lKey, logentry.TablePut{Key: badKey, Value: []byte{0x01}})
		_, err = coordKey.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		ue, ok = errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "global") {
			t.Fatalf("ListShardActiveDMLJobs(corrupt key) = %T (%v), want *UnreadableJobStateError naming global", err, err)
		}
	})

	t.Run("corrupt_catalog_table_descriptor_in_ListShardPendingDDL", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l, step("CREATE TABLE badtbl (id INT64, PRIMARY KEY (id))"))
		tblID := tableIDOf(t, l, "badtbl")
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: []byte{0xff}})
		coord := NewJobCoordinator(l)
		_, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "badtbl") {
			t.Fatalf("ListShardPendingDDL(corrupt descriptor) = %T (%v), want *UnreadableJobStateError naming badtbl", err, err)
		}
		if _, isCorrupt := errors.AsType[*catalog.CorruptObjectError](err); !isCorrupt {
			t.Fatalf("expected *catalog.CorruptObjectError in chain: %v", err)
		}
	})

	t.Run("mid_enumeration_ctx_canceled_and_io_close_join_never_wrapped", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l, step("CREATE TABLE a (id INT64, PRIMARY KEY (id))"))
		v, err := l.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()

		ctx, cancel := context.WithCancel(t.Context())
		_, err = listTablesCtx(ctx, v.Scan, func(key []byte) ([]byte, bool, error) {
			cancel()
			return nil, false, context.Canceled
		})
		if !errors.Is(err, context.Canceled) || isUnreadable(err) {
			t.Fatalf("listTablesCtx(cancel) = %v, want context.Canceled unwrapped", err)
		}
		if _, isCorrupt := errors.AsType[*catalog.CorruptObjectError](err); isCorrupt {
			t.Fatalf("listTablesCtx(cancel) wrapped context.Canceled as *CorruptObjectError: %v", err)
		}

		ioErr := errors.New("disk read boom")
		closeErr := errors.New("view close boom")
		joined := errors.Join(ioErr, closeErr)
		_, err = listTablesCtx(t.Context(), func(lower, upper []byte, fn func(key, value []byte) error) error {
			return joined
		}, v.Get)
		if !errors.Is(err, ioErr) || !errors.Is(err, closeErr) || isUnreadable(err) {
			t.Fatalf("listTablesCtx(io+close) = %v, want raw joined error unwrapped", err)
		}
		if _, isCorrupt := errors.AsType[*catalog.CorruptObjectError](err); isCorrupt {
			t.Fatalf("listTablesCtx(io+close) wrapped I/O error as *CorruptObjectError: %v", err)
		}
	})
}

func TestInternalErrorInsideDMLChunkMarksJobFailedWithoutReturningError(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l, step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id, v) VALUES (1, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE t SET v = 20",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid := parseJobIDTest(t, res.JobID)
	coord := NewJobCoordinator(l)
	tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%v, %v), want 1", tasks, err)
	}
	out, err := classifyDMLChunkErr(t.Context(), coord, l, shardmap.GlobalID, tasks[0], errors.New("not internal"), 10)
	if err == nil || out != nil {
		t.Fatalf("untyped error = (%#v, %v), want (nil, err)", out, err)
	}
	out, err = classifyDMLChunkErr(t.Context(), coord, l, shardmap.GlobalID, tasks[0], dberr.Internal(errors.New("chunk bug")), 10)
	if err != nil || out != (DMLChunkFailed{Reason: reasons.Internal}) {
		t.Fatalf("INTERNAL inside DML chunk = (%#v, %v), want (DMLChunkFailed{INTERNAL}, nil)", out, err)
	}
	activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
	if err != nil {
		t.Fatal(err)
	}
	raw, found := readKV(t, l, activeKey)
	if !found {
		t.Fatalf("active DML job record missing after INTERNAL in chunk")
	}
	rec, derr := jobfmt.DecodeJobRecord(raw)
	if derr != nil {
		t.Fatal(derr)
	}
	if rec.State() != jobfmt.JobStateFailed {
		t.Fatalf("job state = %s, want FAILED", rec.State())
	}
}

func TestRealUnknownCommitAndLeaderLossChunkOutcomes(t *testing.T) {
	t.Run("ddl_backfill_unknown_commit_and_leader_loss", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l, step("CREATE TABLE bu (id INT64, k INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO bu (id, k) VALUES (1, 10)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		sj, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE bu ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid := parseJobIDTest(t, sj.JobID)
		coord := NewJobCoordinator(l)
		metaJobs, err := coord.ListActiveMetaDDLJobs(t.Context())
		if err != nil || len(metaJobs) != 1 {
			t.Fatalf("metaJobs = (%v, %v), want 1", metaJobs, err)
		}
		tbl := mustTable(t, l, "bu")
		var addIdx catalog.PendingAddIndex
		for _, p := range tbl.PendingDDL {
			if op, ok := p.(catalog.PendingAddIndex); ok && op.DDLHeader().JobID == jid {
				addIdx = op
				break
			}
		}
		if addIdx.IndexID == 0 {
			t.Fatalf("missing PendingAddIndex for %s on bu: %+v", jid, tbl.PendingDDL)
		}
		task := PendingDDLTask{
			TableID:      metaJobs[0].Record.Spec.(jobfmt.DDLJobSpec).TableID,
			TenantTypeID: tbl.TenantTypeID(),
			JobID:        jid,
			Target:       BackfillIndexTarget{IndexID: addIdx.IndexID},
			Expected:     addIdx.DDLHeader(),
		}
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 42}, nil
			},
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, metaJobs[0].Record.Owner, 10, false)
		l.adj = origAdj
		if err != nil || out != (ChunkConflict{LastLSN: 42}) {
			t.Fatalf("ExecuteDDLChunk(Unknown) = (%#v, %v), want ChunkConflict{42}", out, err)
		}
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "lost")
			},
		}
		out, err = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, metaJobs[0].Record.Owner, 10, false)
		l.adj = origAdj
		if err != nil || out != (ChunkNotLeader{}) {
			t.Fatalf("ExecuteDDLChunk(LeaderUnavailable) = (%#v, %v), want ChunkNotLeader", out, err)
		}
	})

	t.Run("dml_chunk_unknown_commit_and_leader_loss", func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l, step("CREATE TABLE du (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO du (id, v) VALUES (1, 10)")}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE du SET v = 20",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatal(err)
		}
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("tasks = (%v, %v), want 1", tasks, err)
		}
		origAdj := l.adj
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 43}, nil
			},
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10)
		l.adj = origAdj
		if err != nil || out != (DMLChunkConflict{LastLSN: 43}) {
			t.Fatalf("ExecuteDMLChunk(Unknown) = (%#v, %v), want DMLChunkConflict{LastLSN:43}", out, err)
		}
		l.adj = &dmlCaptureAdjudicator{
			Adjudicator: origAdj,
			commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "lost")
			},
		}
		out, err = coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10)
		l.adj = origAdj
		if err != nil || out != (DMLChunkNotLeader{}) {
			t.Fatalf("ExecuteDMLChunk(LeaderUnavailable) = (%#v, %v), want DMLChunkNotLeader", out, err)
		}
	})
}

func TestCorruptDescriptorAtAllJobBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, l *Processor, c *JobCoordinator, j MetaDDLJob, tbl ids.ObjectID) error
	}{
		{"PromoteDDLJob", func(t *testing.T, _ *Processor, c *JobCoordinator, j MetaDDLJob, tbl ids.ObjectID) error {
			_, err := c.PromoteDDLJob(t.Context(), j.Record.ID, tbl, catalog.StageDeleteOnly)
			return err
		}},
		{"FinalizeDDLJob", func(t *testing.T, _ *Processor, c *JobCoordinator, j MetaDDLJob, tbl ids.ObjectID) error {
			_, err := c.FinalizeDDLJob(t.Context(), j.Record.ID, tbl, 0)
			return err
		}},
		{"FailDDLJob", func(t *testing.T, _ *Processor, c *JobCoordinator, j MetaDDLJob, tbl ids.ObjectID) error {
			_, err := c.FailDDLJob(t.Context(), j.Record.ID, tbl, reasons.CheckViolation, "x")
			return err
		}},
		{"CheckDDLJobPrivilege", func(t *testing.T, _ *Processor, c *JobCoordinator, j MetaDDLJob, _ ids.ObjectID) error {
			_, err := c.CheckDDLJobPrivilege(t.Context(), j.Record.ID, j.Record.Spec.(jobfmt.DDLJobSpec), j.Record.Owner)
			return err
		}},
		{"checkChunkFenceAt", func(t *testing.T, l *Processor, _ *JobCoordinator, j MetaDDLJob, tbl ids.ObjectID) error {
			_, err := checkChunkFenceAt(t.Context(), l, shardmap.GlobalID, PendingDDLTask{TableID: tbl, JobID: j.Record.ID}, 0)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, l, step("CREATE TABLE bad (id INT64, k INT64, PRIMARY KEY (id))"))
			if _, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: "START JOB ALTER TABLE bad ADD INDEX (k)", Cap: internalcap.MintLoopbackJob()}, nil); err != nil {
				t.Fatal(err)
			}
			c := NewJobCoordinator(l)
			jobs, err := c.ListActiveMetaDDLJobs(t.Context())
			if err != nil || len(jobs) != 1 {
				t.Fatalf("jobs = %v, %v", jobs, err)
			}
			tbl := tableIDOf(t, l, "bad")
			commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tbl), Value: []byte{0xff}})
			err = tc.run(t, l, c, jobs[0], tbl)
			ue, ok := errors.AsType[*UnreadableJobStateError](err)
			if !ok {
				t.Fatalf("%s error = %T (%v), want *UnreadableJobStateError", tc.name, err, err)
			}
			if !strings.Contains(ue.Error(), formatUint64(uint64(tbl))) {
				t.Fatalf("%s error = %q, want table ID %d", tc.name, ue.Error(), uint64(tbl))
			}
		})
	}

	t.Run("prepareLinkValidation_corrupt_target_descriptor", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE child (id INT64, pid INT64, PRIMARY KEY (id))"),
		)
		parentID := tableIDOf(t, l, "parent")
		childTbl := mustTable(t, l, "child")
		childTbl.Links = append(childTbl.Links, catalog.Link{
			ID:           1,
			TargetTable:  parentID,
			TargetSchema: catalog.PublicName,
			Columns:      []catalog.ColumnID{childTbl.Columns[1].ID},
		})
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(parentID), Value: []byte{0xff}})
		v, err := l.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		_, err = prepareLinkValidation(catalog.Get(v.Get), childTbl, 1)
		err = wrapCatalogErr(shardmap.GlobalID, err)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), formatUint64(uint64(parentID))) {
			t.Fatalf("prepareLinkValidation = %T (%v), want *UnreadableJobStateError naming table %d", err, err, uint64(parentID))
		}
	})

	t.Run("ExecuteDDLChunk_on_delete_corrupt_queue_descriptor", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE QUEUE bad_q (id INT64, body STRING)"),
			step("CREATE TABLE od_bad_t (id INT64, body STRING, PRIMARY KEY (id))"),
		)
		if _, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB ALTER TABLE od_bad_t ADD ON DELETE h_bad EMIT INTO bad_q (id, body) VALUES (id, body)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil); err != nil {
			t.Fatalf("StartJob ADD ON DELETE: %v", err)
		}
		c := NewJobCoordinator(l)
		tasks, err := c.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardPendingDDL = (%+v, %v), want 1 task", tasks, err)
		}
		if _, ok := tasks[0].Target.(ValidateOnDeleteTarget); !ok {
			t.Fatalf("task target = %T, want ValidateOnDeleteTarget", tasks[0].Target)
		}
		v, err := l.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		qTarget, found, err := catalog.Get(v.Get).Name(catalog.PublicID, "bad_q")
		_ = v.Close()
		if err != nil || !found {
			t.Fatalf("lookup bad_q = (%+v, %v, %v)", qTarget, found, err)
		}
		qID := qTarget.ID
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(qID), Value: []byte{0xff}})
		owner := jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      []jobfmt.JobRole{{ID: opt.None[catalog.ObjectID](), Name: "admin"}},
			Credential: jobfmt.NoCredential{},
		}
		_, err = c.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], owner, 10, false)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), formatUint64(uint64(qID))) {
			t.Fatalf("ExecuteDDLChunk(corrupt queue) = %T (%v), want *UnreadableJobStateError naming queue %d", err, err, uint64(qID))
		}
	})

	t.Run("checkDMLSlotPrivileges_target_and_source_descriptors", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l,
			step("CREATE TABLE src_t (id INT64, v INT64, PRIMARY KEY (id))"),
			step("CREATE TABLE dst_t (id INT64, v INT64, PRIMARY KEY (id))"),
			step("CREATE ROLE r_ins"),
			step("GRANT INSERT, JOB ON TABLE dst_t TO r_ins"),
		)
		_, lpIns := mintNamedToken(t, l, "r_ins", "tok_ins_unreadable", 199)
		srcID := tableIDOf(t, l, "src_t")
		dstID := tableIDOf(t, l, "dst_t")
		spec := jobfmt.DMLJobSpec{
			TargetTableID:     dstID,
			TargetNamespaceID: opt.Some(catalog.PublicID),
			Scope:             jobfmt.DMLCrossTenant{},
			FrozenNow:         0,
			Statement:         jobfmt.DMLInsertSelect{SourceNamespaceID: opt.Some(catalog.PublicID), Source: srcID, HasConflictUpdate: false},
		}
		// Corrupt source descriptor first (target is valid, r_ins passes target INSERT+JOB checks).
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(srcID), Value: []byte{0xff}})
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		authSnap, err := s.Catalog().Auth(s.Scan)
		if err != nil {
			_ = s.Close()
			t.Fatal(err)
		}
		_, err = checkDMLSlotPrivileges(s, authSnap, roleIdentitiesOf(t, s, lpIns), spec, nil)
		_ = s.Close()
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), formatUint64(uint64(srcID))) {
			t.Fatalf("checkDMLSlotPrivileges(corrupt source) = %T (%v), want *UnreadableJobStateError naming %d", err, err, uint64(srcID))
		}
		// Corrupt target descriptor.
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(dstID), Value: []byte{0xff}})
		s2, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		authSnap2, err := s2.Catalog().Auth(s2.Scan)
		if err != nil {
			_ = s2.Close()
			t.Fatal(err)
		}
		_, err = checkDMLSlotPrivileges(s2, authSnap2, roleIdentitiesOf(t, s2, lpIns), spec, nil)
		_ = s2.Close()
		ue, ok = errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), formatUint64(uint64(dstID))) {
			t.Fatalf("checkDMLSlotPrivileges(corrupt target) = %T (%v), want *UnreadableJobStateError naming %d", err, err, uint64(dstID))
		}
	})

	t.Run("jobs_lease_and_cross_pause_corrupt_descriptors", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		batch(t, l, step("CREATE TABLE lease_t (id INT64, v INT64, PRIMARY KEY (id))"))
		tblID := tableIDOf(t, l, "lease_t")
		c := NewJobCoordinator(l)
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: []byte{0xff}})
		if _, err := c.AcquireTableJobLease(t.Context(), tblID, shardmap.GlobalID); !isUnreadable(err) || !strings.Contains(err.Error(), formatUint64(uint64(tblID))) {
			t.Fatalf("AcquireTableJobLease = %T (%v), want *UnreadableJobStateError naming %d", err, err, uint64(tblID))
		}
		s, err := l.sharedRefs.TenantSnapshot(t.Context(), tenant.Key{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
		cerr := CheckCrossTenantDMLSlot(tx, tblID)
		_ = tx.Close()
		if !isUnreadable(cerr) || !strings.Contains(cerr.Error(), formatUint64(uint64(tblID))) {
			t.Fatalf("CheckCrossTenantDMLSlot = %T (%v), want *UnreadableJobStateError naming %d", cerr, cerr, uint64(tblID))
		}
	})
}

func TestUnreadableJobStateAllSixWrappers(t *testing.T) {
	t.Run("control_state", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: []byte{0xff}})
		_, err := NewJobCoordinator(l).IsBackgroundPaused(t.Context())
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "control_state") {
			t.Fatalf("IsBackgroundPaused = %T (%v), want *UnreadableJobStateError naming control_state", err, err)
		}
	})

	t.Run("shard_map", func(t *testing.T) {
		l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.ShardMapKey(), Value: []byte{0xff}})
		jid := parseJobIDTest(t, "01950000-0000-7000-8000-000000000011")
		_, _, err := NewJobCoordinator(l).ReadShardProgress(t.Context(), shardmap.GlobalID, 1, jid)
		ue, ok := errors.AsType[*UnreadableJobStateError](err)
		if !ok || !strings.Contains(ue.Error(), "shard_map") {
			t.Fatalf("ReadShardProgress(corrupt shard_map) = %T (%v), want *UnreadableJobStateError naming shard_map", err, err)
		}
	})

	t.Run("dml_payload_params_cursor_and_descriptor", func(t *testing.T) {
		setup := func(t *testing.T) (*Processor, *JobCoordinator, ActiveDMLTask, ids.JobID, ids.ObjectID) {
			t.Helper()
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, l, step("CREATE TABLE w_t (id INT64, v INT64, PRIMARY KEY (id))"))
			if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO w_t (id, v) VALUES (1, 10)")}, nil, nil); err != nil {
				t.Fatal(err)
			}
			res, _, err := l.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB UPDATE w_t SET v = 20",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			jid := parseJobIDTest(t, res.JobID)
			coord := NewJobCoordinator(l)
			tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("tasks = (%v, %v), want 1", tasks, err)
			}
			return l, coord, tasks[0], jid, tableIDOf(t, l, "w_t")
		}

		t.Run("payload", func(t *testing.T) {
			l, coord, task, jid, _ := setup(t)
			pk, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
			if err != nil {
				t.Fatal(err)
			}
			commitDirectKV(t, l, logentry.TablePut{Key: pk, Value: []byte{0xff}})
			_, err = coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, task, 10)
			if !isUnreadable(err) || !strings.Contains(err.Error(), "payload") || !strings.Contains(err.Error(), jid.String()) {
				t.Fatalf("corrupt payload = %T (%v), want *UnreadableJobStateError naming payload and %s", err, err, jid)
			}
		})

		t.Run("params", func(t *testing.T) {
			l, coord, task, jid, _ := setup(t)
			pk, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
				RawSQL:             "UPDATE w_t SET v = 20",
				Params:             []jobfmt.NamedParamValue{{Name: "p", ValueBytes: []byte{0xff, 0xff}}},
				ReferencedTableIDs: nil,
			})
			if err != nil {
				t.Fatal(err)
			}
			commitDirectKV(t, l, logentry.TablePut{Key: pk, Value: raw})
			_, err = coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, task, 10)
			if !isUnreadable(err) || !strings.Contains(err.Error(), "parameters") || !strings.Contains(err.Error(), jid.String()) {
				t.Fatalf("corrupt params = %T (%v), want *UnreadableJobStateError naming parameters and %s", err, err, jid)
			}
		})

		t.Run("row_cursor", func(t *testing.T) {
			l, coord, task, jid, _ := setup(t)
			ck, err := keyspace.JobRowCursorKey(keyspace.NoTenant(), jid)
			if err != nil {
				t.Fatal(err)
			}
			commitDirectKV(t, l, logentry.TablePut{Key: ck, Value: []byte{0xff}})
			_, err = coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, task, 10)
			if !isUnreadable(err) || !strings.Contains(err.Error(), "row cursor") || !strings.Contains(err.Error(), jid.String()) {
				t.Fatalf("corrupt row cursor = %T (%v), want *UnreadableJobStateError naming row cursor and %s", err, err, jid)
			}
		})

		t.Run("table_descriptor", func(t *testing.T) {
			l, coord, task, _, tblID := setup(t)
			commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: []byte{0xff}})
			_, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, task, 10)
			if !isUnreadable(err) || !strings.Contains(err.Error(), formatUint64(uint64(tblID))) {
				t.Fatalf("corrupt table descriptor = %T (%v), want *UnreadableJobStateError naming table %d", err, err, uint64(tblID))
			}
		})
	})
}

func TestCatalogCorruptObjectErrorSealedKindsAndNoMutation(t *testing.T) {
	nsName, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	objName, err := types.ParseName("object", "tbl")
	if err != nil {
		t.Fatal(err)
	}
	origErr := &catalog.CorruptObjectError{
		Failure: catalog.CorruptDescriptor{ObjectID: 99, Context: opt.None[catalog.CorruptObjectContext]()},
		Cause:   errors.New("raw"),
	}
	scan := catalog.Scan(func(lower, upper []byte, fn func(key, value []byte) error) error {
		switch {
		case string(lower) == string(catalog.NamePrefix(catalog.NoNamespace)):
			val, merr := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: 1})
			if merr != nil {
				return merr
			}
			return fn(catalog.NameKey(catalog.NoNamespace, "public"), val)
		case string(lower) == string(catalog.NamePrefix(1)):
			val, merr := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 99})
			if merr != nil {
				return merr
			}
			return fn(catalog.NameKey(1, "tbl"), val)
		default:
			return nil
		}
	})
	get := catalog.Get(func([]byte) ([]byte, bool, error) {
		return nil, false, origErr
	})
	_, err = catalog.ListObjects[*catalog.Table](scan, get)
	ce, ok := errors.AsType[*catalog.CorruptObjectError](err)
	if !ok || ce == origErr {
		t.Fatalf("ListObjects err = %T (%v), want fresh *CorruptObjectError", err, err)
	}
	if origDesc, isDesc := origErr.Failure.(catalog.CorruptDescriptor); !isDesc || origDesc.Context.IsSome() {
		t.Fatalf("ListObjects mutated original CorruptDescriptor: %+v", origErr.Failure)
	}
	if !strings.Contains(ce.Error(), "public.tbl") || !strings.Contains(ce.Error(), "99") {
		t.Fatalf("fresh error = %q, want public.tbl and 99", ce.Error())
	}
	for _, f := range []catalog.CorruptFailure{
		catalog.CorruptNameKey{NamespaceID: 1},
		catalog.CorruptNameTarget{NamespaceID: 1, Name: opt.Some(objName)},
		catalog.CorruptDescriptor{ObjectID: 99, Context: opt.Some(catalog.CorruptObjectContext{Kind: catalog.KindTable, Schema: nsName, Name: opt.Some(objName)})},
		catalog.CorruptMissingDefinition{ObjectID: 99, Kind: catalog.KindTable, Schema: nsName, Name: opt.Some(objName)},
		catalog.CorruptInvalidSchemaName{NamespaceID: 1},
		catalog.CorruptInvalidObjectName{NamespaceID: 1, ObjectID: 99, Kind: catalog.KindTable, Schema: nsName},
	} {
		msg := (&catalog.CorruptObjectError{Failure: f, Cause: errors.New("raw")}).Error()
		if msg == "" || strings.Contains(msg, "raw") {
			t.Fatalf("variant %T produced bad message %q", f, msg)
		}
	}
}

func formatUint64(v uint64) string {
	return dberr.Sprintf("%d", v).String()
}

func isUnreadable(err error) bool {
	_, ok := errors.AsType[*UnreadableJobStateError](err)
	return ok
}
