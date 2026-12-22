package node

import (
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type testDiskFS struct {
	vfstest.HookFS
	avail atomic.Uint64
}

func newTestDiskFS(avail uint64) *testDiskFS {
	d := &testDiskFS{}
	d.avail.Store(avail)
	d.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnStatfs: func(base vfs.FS, name string) (vfs.DiskSpace, error) {
			space, err := base.Statfs(name)
			space.Avail = d.avail.Load()
			return space, err
		},
	}
	return d
}

// TestDueScheduleDuringDiskFullDoesNotStarveTenantStreamReclaim verifies that
// a due Schedule on the Global Shard does not abort the transition pass with
// DISK_FULL and starve max_age reclamation on shards 1..8.
func TestDueScheduleDuringDiskFullDoesNotStarveTenantStreamReclaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		disk := newTestDiskFS(1 << 40)
		n := leadNode(t, withExecutor(t, Options{FS: disk, Dir: "data", Clock: vc}))
		vc.Freeze()

		mustSQL(t, n,
			"CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING",
			"CREATE SCHEDULE tick WITH (cron = '* * * * *')",
			"CREATE STREAM events (tn tk_string, kind STRING) TENANT KEY (tn) WITH (max_age = '10 seconds')",
		)
		ver, err := n.router.MetaCatalogVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := n.syncer.SyncAllTo(t.Context(), ver); err != nil {
			t.Fatal(err)
		}
		typeID := tkTenant(t, n.leader, "x").TypeID()
		sm := shardmap.Default()
		var tn tenant.Key
		var sh *shardUnit
		for i := range 1000 {
			raw := string(rune('a'+(i%26))) + "-" + time.Duration(i).String()
			sid := sm.ShardForTenant(typeID, raw)
			if sid != shardmap.GlobalID && sid != shardmap.MetaID {
				tn, err = tenant.Parse(typeID, raw, "the tenant ID")
				if err != nil {
					t.Fatal(err)
				}
				sh = n.byID[sid]
				break
			}
		}
		if sh == nil {
			t.Fatal("failed to locate a tenant on shard 1..8")
		}
		if err := execOn(t.Context(), n.leader, tn, "EMIT INTO events (kind) VALUES ('k')"); err != nil {
			t.Fatal(err)
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		streams, err := catalog.ListObjects[*catalog.Stream](v.Scan, v.Get)
		_ = v.Close()
		if err != nil || len(streams) != 1 {
			t.Fatalf("tenant shard streams = %v, %v", streams, err)
		}
		streamID := streams[0].Def.ID
		if got := readStream(t, sh, streamID).stats.VisibleCount; got != 1 {
			t.Fatalf("before expiry visible events = %d, want 1", got)
		}

		if _, err := vc.Advance(2 * time.Minute); err != nil {
			t.Fatal(err)
		}
		disk.avail.Store(uint64(n.diskMon.StopBytes()) - 1)
		if err := n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		if !n.diskMon.IsDiskFull() {
			t.Fatal("expected node to enter DISK_FULL")
		}
		if err := n.AdvanceTransitions(t.Context(), vc.Now()); err != nil {
			t.Fatal(err)
		}
		if got := readStream(t, sh, streamID).stats.VisibleCount; got != 0 {
			t.Fatalf("after DISK_FULL transition pass with due schedule, shard %q visible events = %d, want 0", sh.id, got)
		}
	})
}

// TestDiskMonOnRecoverWakesStreamColumnarAndOutbox confirms that exiting
// DISK_FULL wakes stream transitions, columnar steps, and outbox upkeep.
func TestDiskMonOnRecoverWakesStreamColumnarAndOutbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		disk := newTestDiskFS(1 << 40)
		n := leadNode(t, withExecutor(t, Options{FS: disk, Dir: "data", Clock: vc}))
		vc.Freeze()
		n.o.Executor.RunUntilQuiet()

		stop := uint64(n.diskMon.StopBytes())
		disk.avail.Store(stop - 1)
		if err := n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		if !n.diskMon.IsDiskFull() {
			t.Fatal("expected node to enter DISK_FULL")
		}
		n.o.Executor.RunUntilQuiet()

		disk.avail.Store(stop + (1 << 30))
		if err := n.RefreshDiskSpace(); err != nil {
			t.Fatal(err)
		}
		if n.diskMon.IsDiskFull() {
			t.Fatal("expected node to exit DISK_FULL")
		}
		counts := n.o.Executor.RunUntilQuiet()
		if counts["stream transitions"] == 0 {
			t.Fatalf("OnRecover did not wake stream transitions: %v", counts)
		}
		if counts["columnar steps"] == 0 {
			t.Fatalf("OnRecover did not wake columnar steps: %v", counts)
		}
		if counts["outbox upkeep"] == 0 {
			t.Fatalf("OnRecover did not wake outbox upkeep: %v", counts)
		}
	})
}

// TestStopBytesIncludesKVColumnarAndStreamWorkspaces verifies that W_KV,
// largestLivePart + FrameOverheadBytes, and MaxSegmentBytes each move
// diskmon.Monitor.StopBytes() above its default base.
func TestStopBytesIncludesKVColumnarAndStreamWorkspaces(t *testing.T) {
	const (
		tblID   ids.ObjectID     = 9
		typeID  ids.TenantTypeID = 100
		numCols                  = 140
	)
	vc := clock.NewVirtual(clock.Real{})
	ex := backgroundtest.New(t, vc)
	segSize := int64(stream.DefaultSegmentSize) + (1 << 20)
	sm, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
		Tables:            kv.Options{Clock: vc, Executor: ex},
		StreamSegmentSize: segSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := sm.Close(); cerr != nil {
			t.Error(cerr)
		}
	})
	kvStore, stStore := sm.Layers()
	if stStore.MaxSegmentBytes() != segSize {
		t.Fatalf("MaxSegmentBytes = %d, want %d", stStore.MaxSegmentBytes(), segSize)
	}

	disk := newTestDiskFS(1 << 40)
	if err := disk.Mkdir("data"); err != nil {
		t.Fatal(err)
	}
	m := diskmon.New(diskmon.Config{
		FS:            disk,
		Dir:           "data",
		InMemory:      false,
		Clock:         vc,
		Logger:        nil,
		StopOnFailure: func(error) {},
		KVStores:      []*kv.EngineStore{kvStore},
		RefStepMax:    func() int64 { return 0 },
		DataShards:    []*statemachine.Machine{sm},
	})
	initKV := uint64(kvStore.StepBytesMax())
	baseNoExtra := initKV + uint64(columnar.DefaultTargetFileBytes) + uint64(stream.DefaultSegmentSize) + diskmon.TxLimitBytes + diskmon.ReservedMarginBytes

	// Stream MaxSegmentBytes moves StopBytes above stream.DefaultSegmentSize.
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	wantStream := initKV + uint64(columnar.DefaultTargetFileBytes) + uint64(segSize) + diskmon.TxLimitBytes + diskmon.ReservedMarginBytes
	if got := uint64(m.StopBytes()); got != wantStream || got <= baseNoExtra {
		t.Fatalf("StopBytes with custom StreamSegmentSize = %d, want %d (> %d)", got, wantStream, baseNoExtra)
	}

	// Write table descriptor and one RowGroup of rows so W_KV increases.
	desc, err := proto.Marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{TenantTypeId: uint64(typeID)}}})
	if err != nil {
		t.Fatal(err)
	}
	tn := keyspace.ForTenant(typeID, "a")
	rowPrefix, err := tablekey.TableRowPrefix(tblID, tn)
	if err != nil {
		t.Fatal(err)
	}
	muts := make([]logentry.Mutation, 0, 1+2*colpart.RowGroupRows)
	muts = append(muts, logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: desc})
	for i := range colpart.RowGroupRows {
		rid := ids.RowID(i + 1)
		var pkBuf [8]byte
		binary.BigEndian.PutUint64(pkBuf[:], uint64(rid))
		rk := slices.Concat(rowPrefix, pkBuf[:])
		mk, err := tablekey.RowIdMapKey(tblID, tn, rid)
		if err != nil {
			t.Fatal(err)
		}
		val := binary.AppendUvarint([]byte{0}, uint64(rid))
		muts = append(muts,
			logentry.TablePut{Key: mk, Value: pkBuf[:]},
			logentry.TablePut{Key: rk, Value: val},
		)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: vc.Now(), Mutations: muts})
	if err != nil {
		t.Fatal(err)
	}
	if err := sm.Apply(1, data); err != nil {
		t.Fatal(err)
	}
	wKV := uint64(kvStore.StepBytesMax())
	if wKV <= initKV {
		t.Fatalf("expected kvStore.StepBytesMax() (%d) > initial (%d) after applying writes", wKV, initKV)
	}
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	wantKV := wKV + uint64(columnar.DefaultTargetFileBytes) + uint64(segSize) + diskmon.TxLimitBytes + diskmon.ReservedMarginBytes
	if got := uint64(m.StopBytes()); got != wantKV {
		t.Fatalf("StopBytes with W_KV=%d = %d, want %d", wKV, got, wantKV)
	}

	// Seal one incompressible RowGroup into a single .cpart > DefaultTargetFileBytes.
	if _, err := sm.TrackProjection(tblID, typeID); err != nil {
		t.Fatal(err)
	}
	v, err := sm.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	cols := make([]colpart.Column, numCols)
	for i := range cols {
		cols[i] = colpart.Column{ID: uint64(i + 1), Kind: colpart.KindBytes16}
	}
	rng := rand.New(rand.NewPCG(1, 2))
	fill := func(r *colpart.Row, _, _ []byte) (bool, error) {
		r.KVBytes = numCols * 16
		r.Values = r.Values[:0]
		for range numCols {
			var b16 [16]byte
			binary.LittleEndian.PutUint64(b16[:8], rng.Uint64())
			binary.LittleEndian.PutUint64(b16[8:], rng.Uint64())
			r.Values = append(r.Values, colpart.Value{Bytes16: b16})
		}
		return true, nil
	}
	b, err := v.BuildSeal(tblID, typeID, []statemachine.SealTarget{{Tenant: tn, RowID: colpart.RowGroupRows}}, cols, fill)
	if err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	if len(b.Parts()) != 1 {
		_ = v.Close()
		t.Fatalf("BuildSeal wrote %d parts, want 1", len(b.Parts()))
	}
	if _, err := sm.InstallProjection(b); err != nil {
		_ = v.Close()
		t.Fatal(err)
	}
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	largest := uint64(sm.ColumnarStats().LargestLivePartBytes)
	if largest <= uint64(columnar.DefaultTargetFileBytes) {
		t.Fatalf("LargestLivePartBytes = %d, want > %d", largest, columnar.DefaultTargetFileBytes)
	}
	if err := m.Refresh(); err != nil {
		t.Fatal(err)
	}
	wantAll := uint64(kvStore.StepBytesMax()) + (largest + uint64(columnar.FrameOverheadBytes)) + uint64(segSize) + diskmon.TxLimitBytes + diskmon.ReservedMarginBytes
	if got := uint64(m.StopBytes()); got != wantAll {
		t.Fatalf("StopBytes with largestLivePart=%d = %d, want %d", largest, got, wantAll)
	}
}
