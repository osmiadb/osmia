package backup

import (
	"bytes"
	"crypto/rand"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

func TestApplyPreStartFixupPausesRunningJobs(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000041")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000042")
	sm := makeShardMap(1, 1)
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	tBase := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	farFuture := fixupFixedClock{now: time.Date(2035, 6, 1, 0, 0, 0, 0, time.UTC)}
	pausedAt := ids.EpochMicrosOf(tBase.Add(time.Minute))

	const (
		tblSharedID    = ids.ObjectID(10)
		tblPausedID    = ids.ObjectID(11)
		tblNoPendingID = ids.ObjectID(12)
		tblSecondID    = ids.ObjectID(13)
		tblMissingID   = ids.ObjectID(999)
	)
	runA, rawRunA := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000101", tblSharedID, jobfmt.StatusRunning{}, 1111, 0)
	runB, rawRunB := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000102", tblSharedID, jobfmt.StatusRunning{}, 2222, 2)
	runMiss, rawRunMiss := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000103", tblMissingID, jobfmt.StatusRunning{}, 3333, 1)
	runNoPend, rawRunNoPend := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000104", tblNoPendingID, jobfmt.StatusRunning{}, 4444, 0)
	runSecond, rawRunSecond := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000109", tblSecondID, jobfmt.StatusRunning{}, 9999, 8)
	alreadyPaused, rawPaused := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000105", tblPausedID, jobfmt.StatusPaused{}, 5555, 4)
	pausedMax, rawPausedMax := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000110", tblPausedID, jobfmt.StatusPaused{}, 5556, math.MaxUint64)
	succeeded, rawSucceeded := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000106", tblNoPendingID, jobfmt.StatusSucceeded{FinishedAt: 6666}, 6000, math.MaxUint64)
	killed, rawKilled := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000107", tblNoPendingID, jobfmt.StatusKilled{FinishedAt: 7777}, 7000, math.MaxUint64)
	failed, rawFailed := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000108", tblNoPendingID, jobfmt.StatusFailed{
		FinishedAt:   opt.Some(ids.EpochMicros(8888)),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 8000, math.MaxUint64)

	descShared := encodeTestPendingTableDesc(t, tblSharedID, []pendingIdxSpec{
		{jobID: runA.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 0, paused: false},
		{jobID: runB.ID, indexID: 2, colID: 3, stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY, stopSeq: 2, paused: false},
	})
	descSecond := encodeTestPendingTableDesc(t, tblSecondID, []pendingIdxSpec{
		{jobID: runSecond.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 8, paused: false},
	})
	descPaused := encodeTestPendingTableDesc(t, tblPausedID, []pendingIdxSpec{
		{jobID: alreadyPaused.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 4, paused: true},
	})
	descNoPending := encodeTestPendingTableDesc(t, tblNoPendingID, nil)

	stageDB := func(t *testing.T, metaMuts []logentry.Mutation) (*vfs.Mem, []ids.ShardID) {
		t.Helper()
		mem := vfs.NewMem()
		allShards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, shardmap.DataShardID(1)}
		ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
		defer func() {
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		}()
		rawOld := testHistoryFromDBID(t, oldID, 1).Bytes()
		for _, sid := range allShards {
			isMeta := sid == shardmap.MetaID
			m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
				CatalogOnly: isMeta,
				Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
			})
			if err != nil {
				t.Fatal(err)
			}
			var muts []logentry.Mutation
			var catVer logentry.LSN
			if isMeta {
				sk, serr := stamp.GenerateSigningKey(rand.Reader, opt.None[stamp.SigningKey]())
				if serr != nil {
					t.Fatal(serr)
				}
				rawKey := sk.Bytes()
				muts = append(muts,
					logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
					logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
				)
				muts = append(muts, metaMuts...)
			} else {
				catVer = 1
				muts = append(muts, logentry.TablePut{Key: []byte{0x01, 'd'}, Value: []byte("v")})
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(tBase), CatalogVersion: catVer, Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
			if err := m.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}
		return mem, allShards
	}

	baseMetaMuts := []logentry.Mutation{
		logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descShared},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblPausedID), Value: descPaused},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblNoPendingID), Value: descNoPending},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblSecondID), Value: descSecond},
		logentry.TablePut{Key: keyspace.JobKey(runSecond.ID), Value: rawRunSecond},
		logentry.TablePut{Key: keyspace.JobKey(runA.ID), Value: rawRunA},
		logentry.TablePut{Key: keyspace.JobKey(runB.ID), Value: rawRunB},
		logentry.TablePut{Key: keyspace.JobKey(runMiss.ID), Value: rawRunMiss},
		logentry.TablePut{Key: keyspace.JobKey(runNoPend.ID), Value: rawRunNoPend},
		logentry.TablePut{Key: keyspace.JobKey(alreadyPaused.ID), Value: rawPaused},
		logentry.TablePut{Key: keyspace.JobKey(pausedMax.ID), Value: rawPausedMax},
		logentry.TablePut{Key: keyspace.JobKey(succeeded.ID), Value: rawSucceeded},
		logentry.TablePut{Key: keyspace.JobKey(killed.ID), Value: rawKilled},
		logentry.TablePut{Key: keyspace.JobKey(failed.ID), Value: rawFailed},
	}

	modes := []struct {
		name           string
		mode           FixupMode
		wantDataLSN    logentry.LSN
		wantDataCatVer logentry.LSN
	}{
		{name: "restore", mode: FixupRestore{PausedAt: pausedAt}, wantDataLSN: 1, wantDataCatVer: 1},
		{name: "clone", mode: FixupClone{PausedAt: pausedAt}, wantDataLSN: 2, wantDataCatVer: 1},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			mem, allShards := stageDB(t, baseMetaMuts)
			seeds, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), tc.mode, farFuture)
			if err != nil {
				t.Fatalf("ApplyPreStartFixup: %v", err)
			}
			for _, s := range seeds {
				want := tc.wantDataLSN
				if s.ShardID == shardmap.MetaID {
					want = 2
				}
				if s.AppliedLSN != want {
					t.Errorf("seed %q AppliedLSN = %d, want %d", s.ShardID, s.AppliedLSN, want)
				}
			}

			ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
			defer func() {
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			for _, sid := range []ids.ShardID{shardmap.GlobalID, shardmap.DataShardID(1)} {
				dm, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
					Tables: kv.Options{Clock: clock.Real{}, Executor: ex},
				})
				if err != nil {
					t.Fatal(err)
				}
				if dm.AppliedLSN() != tc.wantDataLSN || dm.CatalogVersion() != tc.wantDataCatVer {
					t.Errorf("data shard %q = (LSN=%d, CatVer=%d), want (%d, %d)", sid, dm.AppliedLSN(), dm.CatalogVersion(), tc.wantDataLSN, tc.wantDataCatVer)
				}
				if err := dm.Close(); err != nil {
					t.Fatal(err)
				}
			}

			mm, err := statemachine.Open(mem, "/stage/shards/meta", statemachine.Options{
				CatalogOnly: true,
				Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := mm.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			if mm.AppliedLSN() != 2 || mm.CatalogVersion() != 2 {
				t.Fatalf("meta = (LSN=%d, CatVer=%d), want (2, 2)", mm.AppliedLSN(), mm.CatalogVersion())
			}
			v, err := mm.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := v.Close(); err != nil {
					t.Fatal(err)
				}
			}()

			for _, rec := range []jobfmt.JobRecord{runA, runB, runMiss, runNoPend, runSecond} {
				rec.Status = jobfmt.StatusPaused{}
				rec.StopSeq++
				want, eerr := jobfmt.EncodeJobRecord(rec)
				if eerr != nil {
					t.Fatal(eerr)
				}
				got, found, gerr := v.Get(keyspace.JobKey(rec.ID))
				if gerr != nil || !found || !bytes.Equal(got, want) {
					t.Fatalf("job %s = %x (found=%v err=%v), want %x", rec.ID, got, found, gerr, want)
				}
			}
			for _, table := range []struct {
				id       ids.ObjectID
				wantStop map[ids.JobID]uint64
			}{
				{tblSharedID, map[ids.JobID]uint64{runA.ID: 1, runB.ID: 3}},
				{tblSecondID, map[ids.JobID]uint64{runSecond.ID: 9}},
			} {
				desc, found, derr := catalog.Get(v.Get).Descriptor(table.id)
				if derr != nil || !found {
					t.Fatalf("table %d descriptor missing: found=%v err=%v", table.id, found, derr)
				}
				for _, p := range desc.(*catalog.Table).PendingDDL {
					h := p.DDLHeader()
					stopSeq, ok := table.wantStop[h.JobID]
					if !ok || !h.Paused || h.StopSeq != stopSeq {
						t.Fatalf("table %d pending DDL %+v, want paused stop_seq %d", table.id, h, stopSeq)
					}
					delete(table.wantStop, h.JobID)
				}
				if len(table.wantStop) != 0 {
					t.Fatalf("table %d missing pending DDL headers: %v", table.id, table.wantStop)
				}
			}
			for _, unchanged := range []struct {
				name string
				key  []byte
				want []byte
			}{
				{"paused_job", keyspace.JobKey(alreadyPaused.ID), rawPaused},
				{"paused_max_job", keyspace.JobKey(pausedMax.ID), rawPausedMax},
				{"succeeded_job", keyspace.JobKey(succeeded.ID), rawSucceeded},
				{"killed_job", keyspace.JobKey(killed.ID), rawKilled},
				{"failed_ddl_job", keyspace.JobKey(failed.ID), rawFailed},
				{"paused_table_desc", keyspace.DescriptorKey(tblPausedID), descPaused},
				{"no_pending_table_desc", keyspace.DescriptorKey(tblNoPendingID), descNoPending},
			} {
				got, found, gerr := v.Get(unchanged.key)
				if gerr != nil || !found || !bytes.Equal(got, unchanged.want) {
					t.Errorf("%s bytes changed (found=%v err=%v)", unchanged.name, found, gerr)
				}
			}
		})
	}

	t.Run("error_stop_seq_exhausted", func(t *testing.T) {
		exh, rawExh := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000201", tblMissingID, jobfmt.StatusRunning{}, 1, math.MaxUint64)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(exh.ID), Value: rawExh},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: pausedAt}, farFuture); err == nil || !strings.Contains(err.Error(), "stop_seq exhausted") {
			t.Fatalf("err = %v, want stop_seq exhausted", err)
		}
	})

	t.Run("error_stop_seq_mismatch", func(t *testing.T) {
		mis, rawMis := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000202", tblSharedID, jobfmt.StatusRunning{}, 1, 5)
		descMis := encodeTestPendingTableDesc(t, tblSharedID, []pendingIdxSpec{
			{jobID: mis.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 2, paused: false},
		})
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descMis},
			logentry.TablePut{Key: keyspace.JobKey(mis.ID), Value: rawMis},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: pausedAt}, farFuture); err == nil || !strings.Contains(err.Error(), "disagrees") {
			t.Fatalf("err = %v, want stop_seq mismatch error", err)
		}
	})

	t.Run("error_non_table_descriptor", func(t *testing.T) {
		nsBytes, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: tblSharedID})
		if err != nil {
			t.Fatal(err)
		}
		bad, rawBad := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000203", tblSharedID, jobfmt.StatusRunning{}, 1, 0)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: nsBytes},
			logentry.TablePut{Key: keyspace.JobKey(bad.ID), Value: rawBad},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: pausedAt}, farFuture); err == nil || !strings.Contains(err.Error(), "want *catalog.Table") {
			t.Fatalf("err = %v, want non-table descriptor error", err)
		}
	})

	t.Run("error_corrupt_job_record", func(t *testing.T) {
		jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000205")
		if err != nil {
			t.Fatal(err)
		}
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: []byte{0xff}},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: pausedAt}, farFuture); err == nil || !strings.Contains(err.Error(), "decode job "+jid.String()) {
			t.Fatalf("err = %v, want job decode error", err)
		}
	})

	t.Run("error_job_key_id_mismatch", func(t *testing.T) {
		otherID, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000299")
		_, raw := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000204", tblMissingID, jobfmt.StatusRunning{}, 1, 0)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(otherID), Value: raw},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: pausedAt}, farFuture); err == nil || !strings.Contains(err.Error(), "does not match record ID") {
			t.Fatalf("err = %v, want key/record ID mismatch", err)
		}
	})

	t.Run("skips_non_running_ddl_without_loading_table", func(t *testing.T) {
		nsBytes, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: tblSharedID})
		if err != nil {
			t.Fatal(err)
		}
		p, rawP := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000206", tblSharedID, jobfmt.StatusPaused{}, 1, math.MaxUint64)
		s, rawS := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000207", tblSharedID, jobfmt.StatusSucceeded{FinishedAt: 2}, 1, math.MaxUint64)
		k, rawK := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000208", tblSharedID, jobfmt.StatusKilled{FinishedAt: 3}, 1, math.MaxUint64)
		f, rawF := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000209", tblSharedID, jobfmt.StatusFailed{
			FinishedAt:   opt.Some(ids.EpochMicros(4)),
			Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "boom"},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
		}, 1, math.MaxUint64)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: nsBytes},
			logentry.TablePut{Key: keyspace.JobKey(p.ID), Value: rawP},
			logentry.TablePut{Key: keyspace.JobKey(s.ID), Value: rawS},
			logentry.TablePut{Key: keyspace.JobKey(k.ID), Value: rawK},
			logentry.TablePut{Key: keyspace.JobKey(f.ID), Value: rawF},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{PausedAt: pausedAt}, farFuture); err != nil {
			t.Fatalf("ApplyPreStartFixup returned error on non-running DDL jobs referencing non-table descriptor: %v", err)
		}
	})
}
