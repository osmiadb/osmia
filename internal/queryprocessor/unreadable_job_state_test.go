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
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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

func isUnreadable(err error) bool {
	_, ok := errors.AsType[*UnreadableJobStateError](err)
	return ok
}

var _ ids.JobID
