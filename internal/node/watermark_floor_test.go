package node

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/node/internal/termclock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func readWatermarkFloorFile(t *testing.T, dir string) time.Time {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, termclock.FileName))
	if err != nil {
		t.Fatalf("read watermark-floor: %v", err)
	}
	got, err := termclock.DecodeWatermarkFloor(raw)
	if err != nil {
		t.Fatalf("decode watermark-floor: %v", err)
	}
	return got.Time()
}

type fixedNodeClock struct{ now time.Time }

func (c fixedNodeClock) WallNow() clock.Wall { return clock.WallOf(c.now) }
func (c fixedNodeClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

func TestWatermarkFloorSurvivesBackwardClockAcrossRestart(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	tBase := time.Date(2026, 12, 23, 18, 0, 0, 500, time.UTC)
	// Set the persisted watermark floor strictly 1 hour past every applied
	// entry timestamp on n1 so applied entries alone cannot keep the clock high.
	tHi := tBase.Add(time.Hour)
	vclock := fixedNodeClock{now: tBase}

	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: vclock, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 1: %v", err)
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		t.Fatalf("lead node 1: %v", err)
	}
	if err := n1.AdvanceWatermarkFloor(tHi); err != nil {
		t.Fatalf("AdvanceWatermarkFloor: %v", err)
	}
	// Smaller or equal timestamp is ignored without regressing persisted floor.
	if err := n1.AdvanceWatermarkFloor(tHi.Add(-time.Minute)); err != nil {
		t.Fatalf("AdvanceWatermarkFloor backward: %v", err)
	}
	if got := readWatermarkFloorFile(t, dir); !got.Equal(ids.StampOf(tHi).Time()) {
		t.Fatalf("watermark-floor = %v, want %v", got, ids.StampOf(tHi).Time())
	}
	if got := n1.byID[shardmap.MetaID].currentAdj().Stamp(); !got.Time().After(tHi) {
		t.Fatalf("in-process Stamp after AdvanceWatermarkFloor = %v, want > %v", got.Time(), tHi)
	}
	if got := n1.byID[shardmap.MetaID].currentAdj().LeaderTime(); !got.Equal(tBase.Truncate(time.Microsecond)) {
		t.Fatalf("in-process LeaderTime after AdvanceWatermarkFloor = %v, want %v", got, tBase.Truncate(time.Microsecond))
	}
	if err := n1.Close(t.Context(), true); err != nil {
		t.Fatalf("close node 1: %v", err)
	}

	// Step the OS clock backward by an hour before restart.
	vclockBack := fixedNodeClock{now: tBase.Add(-time.Hour)}
	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: vclockBack, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 2: %v", err)
	}
	lead2, err := n2.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead node 2: %v", err)
	}
	if _, _, err := lead2.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TABLE wf (id INT64, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("DDL after restart: %v", err)
	}
	if got, ok := n2.byID[shardmap.MetaID].machine.Views().LeaderTime().Get(); !ok || got <= ids.StampOf(tHi) {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("committed LeaderTime after backward clock restart = (%v, %t), want > %v", got, ok, ids.StampOf(tHi))
	}
	if got := n2.byID[shardmap.GlobalID].currentAdj().Stamp(); !got.Time().After(tHi) {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("global Stamp after backward clock restart = %v, want > %v", got.Time(), tHi)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("close node 2: %v", err)
	}

	// Corrupt watermark-floor file fails Open with ErrDataCorrupted.
	wfPath := filepath.Join(dir, termclock.FileName)
	corrupt, err := os.ReadFile(wfPath)
	if err != nil {
		t.Fatalf("read watermark-floor: %v", err)
	}
	corrupt[len(corrupt)-1] ^= 0xff
	if err := os.WriteFile(wfPath, corrupt, 0o644); err != nil {
		t.Fatalf("corrupt watermark-floor: %v", err)
	}
	_, err = Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: vclockBack, Stop: h.Stop}))
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Open with corrupt watermark-floor = %v, want ErrDataCorrupted", err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}

func TestWatermarkFloorSurvivesLockHandoff(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	tOld := time.Date(2026, 12, 23, 18, 0, 0, 500, time.UTC)
	tHi := tOld.Add(time.Hour)
	vclock := fixedNodeClock{now: tOld}

	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: vclock, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 1: %v", err)
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		_ = n1.Close(context.Background(), false)
		t.Fatalf("lead node 1: %v", err)
	}
	if err := n1.AdvanceWatermarkFloor(tOld); err != nil {
		_ = n1.Close(context.Background(), false)
		t.Fatalf("AdvanceWatermarkFloor tOld: %v", err)
	}

	lockPath := filepath.Clean(filepath.Join(dir, WALDir, "LOCK"))
	var fired atomic.Bool
	var hookErr error
	t.Cleanup(func() {
		if !fired.Load() {
			_ = n1.Close(context.Background(), false)
		}
	})
	hookFS := &vfstest.HookFS{
		Base: vfs.OS{},
		OnLock: func(base vfs.FS, name string) (io.Closer, error) {
			if filepath.Clean(name) == lockPath && fired.CompareAndSwap(false, true) {
				if err := n1.AdvanceWatermarkFloor(tHi); err != nil {
					hookErr = err
					return nil, err
				}
				if err := n1.Close(t.Context(), true); err != nil {
					hookErr = err
					return nil, err
				}
			}
			return base.Lock(name)
		},
	}

	vclockBack := fixedNodeClock{now: tOld.Add(-time.Hour)}
	n2, err := Open(withExecutor(t, Options{FS: hookFS, Dir: dir, Clock: vclockBack, Stop: h.Stop}))
	if !fired.Load() {
		t.Fatal("OnLock hook did not fire")
	}
	if hookErr != nil {
		t.Fatalf("OnLock hook failed: %v", hookErr)
	}
	if err != nil {
		t.Fatalf("open node 2: %v", err)
	}
	t.Cleanup(func() {
		if err := n2.Close(context.Background(), true); err != nil {
			t.Errorf("close node 2: %v", err)
		}
	})
	if _, err := n2.Lead(t.Context()); err != nil {
		t.Fatalf("lead node 2: %v", err)
	}
	if got := n2.byID[shardmap.MetaID].currentAdj().Stamp(); !got.Time().After(tHi) {
		t.Fatalf("meta Stamp after lock handoff = %v, want > %v", got.Time(), tHi)
	}
	closedCut, err := n2.ReserveClosedCut(t.Context())
	if err != nil {
		t.Fatalf("ReserveClosedCut: %v", err)
	}
	if !closedCut.After(tHi) {
		t.Fatalf("ReserveClosedCut after lock handoff = %v, want > %v", closedCut, tHi)
	}
	if err := n2.AdvanceWatermarkFloor(tOld.Add(time.Minute)); err != nil {
		t.Fatalf("AdvanceWatermarkFloor backward after handoff: %v", err)
	}
	if got := readWatermarkFloorFile(t, dir); !got.Equal(ids.StampOf(tHi).Time()) {
		t.Fatalf("watermark-floor after handoff = %v, want %v", got, ids.StampOf(tHi).Time())
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}

func TestReserveClosedCutAndCloseShardTime(t *testing.T) {
	h, _, codes := testHalter()
	vclock := fixedNodeClock{now: time.Date(2026, 12, 23, 19, 0, 0, 0, time.UTC)}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: vclock, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	closedShard, err := n.CloseShardTime(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatalf("CloseShardTime: %v", err)
	}
	if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TABLE ct (id INT64, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	closedCut, err := n.ReserveClosedCut(t.Context())
	if err != nil {
		t.Fatalf("ReserveClosedCut: %v", err)
	}
	if closedCut.Before(closedShard) {
		t.Fatalf("closedCut %v < closedShard %v", closedCut, closedShard)
	}
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "INSERT INTO ct (id) VALUES (1)"},
	}, nil, nil); err != nil {
		t.Fatalf("INSERT after ReserveClosedCut: %v", err)
	}
	if got, ok := n.byID[shardmap.GlobalID].machine.Views().LeaderTime().Get(); !ok || got <= ids.StampOf(closedCut) {
		t.Fatalf("entry LeaderTime after ReserveClosedCut = (%v, %t), want > %v", got, ok, ids.StampOf(closedCut))
	}
}

func TestDatabaseIDPersistsAcrossRestartAndRejectsCorruption(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")

	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 1: %v", err)
	}
	if n1.DatabaseHistory().IsSome() {
		t.Fatal("DatabaseHistory set before Lead")
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		t.Fatalf("lead node 1: %v", err)
	}
	dh1, ok := n1.DatabaseHistory().Get()
	if !ok || dh1.Number() != 1 || dh1.HistoryID() == (ids.HistoryID{}) {
		t.Fatalf("DatabaseHistory after Lead = (%v, %v), want valid with number 1", dh1, ok)
	}
	id1 := dh1.DatabaseID()
	if err := n1.Close(t.Context(), true); err != nil {
		t.Fatalf("close node 1: %v", err)
	}

	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 2: %v", err)
	}
	lead2, err := n2.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead node 2: %v", err)
	}
	dh2, ok := n2.DatabaseHistory().Get()
	if !ok || dh2 != dh1 {
		t.Fatalf("DatabaseHistory after restart = (%v, %v), want %v", dh2, ok, dh1)
	}
	id2 := dh2.DatabaseID()
	if id2 != id1 {
		t.Fatalf("DatabaseID after restart = %v, want %v", id2, id1)
	}
	// Verify database_id is NOT replicated to Data Shards by catalog sync.
	if _, _, err := lead2.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TABLE dbid_check (id INT64, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	if err := n2.syncer.SyncAllTo(t.Context(), n2.meta.catalogVersion()); err != nil {
		t.Fatalf("SyncAllTo: %v", err)
	}
	gv, err := n2.byID[shardmap.GlobalID].machine.Views().View()
	if err != nil {
		t.Fatalf("global view: %v", err)
	}
	_, found, gerr := gv.Get(keyspace.DatabaseIdKey())
	_, foundKey, kerr := gv.Get(keyspace.StampSigningKeyKey())
	gerr = errors.Join(gerr, kerr, gv.Close())
	if gerr != nil || found || foundKey {
		t.Fatalf("global shard database_id/stamp_signing_key = (found=%v, foundKey=%v, err=%v), want (false, false, nil)", found, foundKey, gerr)
	}

	// Corrupt 0x24 database_id with legacy 16 bytes, then with 40 zero bytes,
	// and verify Lead rejects both with ErrDataCorrupted.
	legacyBytes := id1.Bytes()
	metaLT, _ := n2.meta.machine.Views().LeaderTime().Get()
	data16, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: metaLT.Add(ids.DurationMicrosOf(time.Second)),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: legacyBytes[:]}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ticket16 := journaltest.MustAppend(t, t.Context(), n2.meta.log, data16)
	if err := n2.meta.log.WaitCommitted(t.Context(), ticket16); err != nil {
		t.Fatal(err)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("close before 16-byte corruption check: %v", err)
	}

	n3, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open 16-byte corrupted node: %v", err)
	}
	if _, err := n3.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with 16-byte database_id = %v, want ErrDataCorrupted", err)
	}
	var zeroID [ids.DatabaseHistorySize]byte
	n3LT, _ := n3.meta.machine.Views().LeaderTime().Get()
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: n3LT.Add(ids.DurationMicrosOf(2 * time.Second)),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: zeroID[:]}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), n3.meta.log, data)
	if err := n3.meta.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatal(err)
	}
	if err := n3.Close(context.Background(), false); err != nil {
		t.Fatalf("close before zero corruption check: %v", err)
	}

	n4, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open zero-corrupted node: %v", err)
	}
	if _, err := n4.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with zero database_id = %v, want ErrDataCorrupted", err)
	}
	// Restore valid 0x24 and delete 0x2d, then verify Lead returns ErrDataCorrupted.
	rawID1 := id1.Bytes()
	n4LT, _ := n4.meta.machine.Views().LeaderTime().Get()
	dataNoKey, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: n4LT.Add(ids.DurationMicrosOf(3 * time.Second)),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawID1[:]},
			logentry.TableDelete{Key: keyspace.StampSigningKeyKey()},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	tktNoKey := journaltest.MustAppend(t, t.Context(), n4.meta.log, dataNoKey)
	if err := n4.meta.log.WaitCommitted(t.Context(), tktNoKey); err != nil {
		t.Fatal(err)
	}
	if err := n4.Close(context.Background(), false); err != nil {
		t.Fatalf("close before missing 0x2d check: %v", err)
	}
	n5, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open missing-0x2d node: %v", err)
	}
	if _, err := n5.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead without stamp_signing_key = %v, want ErrDataCorrupted", err)
	}
	var zeroSig [32]byte
	n5LT, _ := n5.meta.machine.Views().LeaderTime().Get()
	dataZeroKey, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: n5LT.Add(ids.DurationMicrosOf(4 * time.Second)),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroSig[:]}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tktZeroKey := journaltest.MustAppend(t, t.Context(), n5.meta.log, dataZeroKey)
	if err := n5.meta.log.WaitCommitted(t.Context(), tktZeroKey); err != nil {
		t.Fatal(err)
	}
	if err := n5.Close(context.Background(), false); err != nil {
		t.Fatalf("close before zero 0x2d check: %v", err)
	}
	n6, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open zero-0x2d node: %v", err)
	}
	defer func() {
		if err := n6.Close(context.Background(), false); err != nil {
			t.Errorf("close zero-0x2d node: %v", err)
		}
	}()
	if _, err := n6.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with zero stamp_signing_key = %v, want ErrDataCorrupted", err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}

func TestCatsyncAndRefKVPropagateMinCommitTime(t *testing.T) {
	h, _, codes := testHalter()
	baseTime := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	vclock := fixedNodeClock{now: baseTime}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: vclock, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	// Commit a catalog entry on Meta at a future time via MinCommitTime, while
	// the node's base clock stays at baseTime.
	metaFuture := baseTime.Add(2 * time.Hour)
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE plans (id INT64, PRIMARY KEY (id)) SHARED"},
		{SQL: "CREATE TABLE items (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil); err != nil {
		t.Fatalf("initial DDL: %v", err)
	}
	ans, err := n.meta.currentAdj().Commit(t.Context(), commitrequest.Request{
		Snapshot:           n.meta.log.CommittedLSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(keyspace.ShardMapKey())},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: keyspace.ShardMapKey(), Value: mustMarshalDefaultMap(t)}},
		BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
		MinCommitTime:      opt.Some(ids.StampOf(metaFuture)),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("advance meta time = (%+v, %v)", ans, err)
	}
	n.meta.currentAdj().Release(ans.Ticket)
	if err := n.waitShardApplied(t.Context(), n.meta); err != nil {
		t.Fatal(err)
	}
	// Verify catsync carries Meta's LeaderTime into Data Shard sync via RecordDelta.
	metaVer := n.meta.catalogVersion()
	if err := n.syncer.SyncShardsTo(t.Context(), metaVer, shardmap.GlobalID); err != nil {
		t.Fatalf("SyncShardsTo global: %v", err)
	}
	if got, ok := n.byID[shardmap.GlobalID].machine.Views().LeaderTime().Get(); !ok || got < ids.StampOf(metaFuture) {
		t.Fatalf("global LeaderTime after catalog sync = (%v, %t), want >= %v", got, ok, ids.StampOf(metaFuture))
	}

	// Verify refkv.Source.CommitShared carries Global's LeaderTime into Tenant Shard MinCommitTime.
	globalFuture := metaFuture.Add(time.Hour)
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(globalFuture),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("noncat-global-hlc"), Value: []byte("v")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tkt := journaltest.MustAppend(t, t.Context(), n.global.log, data)
	if err := n.global.log.WaitCommitted(t.Context(), tkt); err != nil {
		t.Fatal(err)
	}
	if err := n.waitShardApplied(t.Context(), n.global); err != nil {
		t.Fatal(err)
	}
	ta := tkTenant(t, lead, "hlc-tenant")
	tid, _ := ta.Get()
	shID := shardmap.Default().ShardForTenant(ta.TypeID(), tid)
	sh := n.byID[shID]
	var gotReq commitrequest.Request
	_, err = n.refSrc.CommitShared(t.Context(), sh.machine.Views().Wait, sh.currentAdj(), commitrequest.Request{
		Tenant:             keyspace.ForTenant(ta.TypeID(), tid),
		Snapshot:           sh.log.CommittedLSN(),
		SharedSnapshot:     opt.Some(n.ref.PublishedLSN()),
		SharedReads:        []commitrequest.Range{commitrequest.Point([]byte("shared-hlc"))},
		BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	}, func(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		gotReq = req
		return commitrequest.Answer{Kind: commitrequest.Committed}, nil
	}, n.refSrc.CatchUp)
	if err != nil {
		t.Fatalf("CommitShared: %v", err)
	}
	if got, ok := gotReq.MinCommitTime.Get(); !ok || got < ids.StampOf(globalFuture) {
		t.Fatalf("CommitShared MinCommitTime = (%v, %t), want >= %v", got, ok, ids.StampOf(globalFuture))
	}
}
