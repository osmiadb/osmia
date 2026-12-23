package node

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecodeWatermarkFloor(f *testing.F) {
	valid, err := EncodeWatermarkFloor(time.Date(2026, 12, 23, 12, 0, 0, 123, time.UTC))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add([]byte(nil))
	f.Add([]byte("OSMW"))
	badMagic := bytes.Clone(valid)
	badMagic[0] = 'X'
	f.Add(badMagic)
	badCRC := bytes.Clone(valid)
	badCRC[15] ^= 0xff
	f.Add(badCRC)
	f.Add(make([]byte, watermarkFloorBytes))

	f.Fuzz(func(t *testing.T, data []byte) {
		var got time.Time
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 16, func() {
			got, err = DecodeWatermarkFloor(data)
		})
		if err != nil {
			return
		}
		reencoded, err := EncodeWatermarkFloor(got)
		if err != nil {
			t.Fatalf("EncodeWatermarkFloor(%v) failed after valid decode: %v", got, err)
		}
		if !bytes.Equal(reencoded, data) {
			t.Fatalf("round-trip mismatch: got %x, want %x", reencoded, data)
		}
	})
}

type fixedNodeClock struct{ now time.Time }

func (c fixedNodeClock) Now() time.Time { return c.now }

func TestWatermarkFloorSurvivesBackwardClockAcrossRestart(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	tHi := time.Date(2026, 12, 23, 18, 0, 0, 500, time.UTC)
	vclock := fixedNodeClock{now: tHi}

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
	if got := watermarkFloorOf(n1); !got.Equal(tHi) {
		t.Fatalf("WatermarkFloor = %v, want %v", got, tHi)
	}
	if got := n1.byID[shardmap.MetaID].currentAdj().LeaderTime(); !got.After(tHi) {
		t.Fatalf("in-process LeaderTime after AdvanceWatermarkFloor = %v, want > %v", got, tHi)
	}
	if err := n1.Close(t.Context(), true); err != nil {
		t.Fatalf("close node 1: %v", err)
	}

	// Step the OS clock backward by an hour before restart.
	vclockBack := fixedNodeClock{now: tHi.Add(-time.Hour)}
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
	if got := n2.byID[shardmap.MetaID].machine.Views().LeaderTime(); !got.After(tHi) {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("committed LeaderTime after backward clock restart = %v, want > %v", got, tHi)
	}
	if got := n2.byID[shardmap.GlobalID].currentAdj().LeaderTime(); !got.After(tHi) {
		_ = n2.Close(context.Background(), false)
		t.Fatalf("global LeaderTime after backward clock restart = %v, want > %v", got, tHi)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("close node 2: %v", err)
	}

	// Corrupt watermark-floor file fails Open with ErrDataCorrupted.
	wfPath := filepath.Join(dir, WatermarkFloorFile)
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
	if got := n.byID[shardmap.GlobalID].machine.Views().LeaderTime(); !got.After(closedCut) {
		t.Fatalf("entry LeaderTime after ReserveClosedCut = %v, want > %v", got, closedCut)
	}
}

func TestDatabaseIDPersistsAcrossRestartAndRejectsCorruption(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")

	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node 1: %v", err)
	}
	if n1.DatabaseID().IsSome() {
		t.Fatal("DatabaseID set before Lead")
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		t.Fatalf("lead node 1: %v", err)
	}
	id1, ok := n1.DatabaseID().Get()
	if !ok {
		t.Fatal("DatabaseID missing after Lead")
	}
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
	id2, ok := n2.DatabaseID().Get()
	if !ok || id2 != id1 {
		t.Fatalf("DatabaseID after restart = (%v, %v), want %v", id2, ok, id1)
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
	gerr = errors.Join(gerr, gv.Close())
	if gerr != nil || found {
		t.Fatalf("global shard database_id = (found=%v, err=%v), want (false, nil)", found, gerr)
	}

	// Corrupt 0x24 database_id with all zeros and verify Lead rejects it.
	var zeroID [ids.DatabaseIDSize]byte
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: n2.meta.machine.Views().LeaderTime().Add(time.Second),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: zeroID[:]}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := n2.meta.log.Append(t.Context(), data)
	if err != nil {
		t.Fatal(err)
	}
	if err := n2.meta.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatal(err)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("close before corruption check: %v", err)
	}

	n3, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open corrupted node: %v", err)
	}
	defer func() {
		if err := n3.Close(context.Background(), false); err != nil {
			t.Errorf("close corrupted node: %v", err)
		}
	}()
	if _, err := n3.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with zero database_id = %v, want ErrDataCorrupted", err)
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
		MinCommitTime:      metaFuture,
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
	if got := n.byID[shardmap.GlobalID].machine.Views().LeaderTime(); got.Before(metaFuture) {
		t.Fatalf("global LeaderTime after catalog sync = %v, want >= %v", got, metaFuture)
	}

	// Verify refkv.Source.CommitShared carries Global's LeaderTime into Tenant Shard MinCommitTime.
	globalFuture := metaFuture.Add(time.Hour)
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: globalFuture,
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("noncat-global-hlc"), Value: []byte("v")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tkt, err := n.global.log.Append(t.Context(), data)
	if err != nil {
		t.Fatal(err)
	}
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
	if gotReq.MinCommitTime.Before(globalFuture) {
		t.Fatalf("CommitShared MinCommitTime = %v, want >= %v", gotReq.MinCommitTime, globalFuture)
	}
}
