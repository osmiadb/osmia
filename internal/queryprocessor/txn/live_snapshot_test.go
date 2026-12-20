package txn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type stubRanges struct{ span keyspace.Span }

func (r stubRanges) Build([]*catalog.Table) ([]keyspace.Span, error) {
	return []keyspace.Span{r.span}, nil
}

func (r stubRanges) Equal(other Ranges) bool {
	o, ok := other.(stubRanges)
	return ok && string(r.span.Start) == string(o.span.Start) && string(r.span.End) == string(o.span.End)
}

type bitmapRebuildBuilder struct {
	shapes
	chunkKey []byte
}

func (b bitmapRebuildBuilder) Rows(_ Rows, _ *catalog.Table, _ []RowChange, _ func([]byte) ([]byte, bool, error), w RowWriter) error {
	return w.SetBitmapBit(b.chunkKey, 3)
}

type timedSnapshot struct {
	*memSnapshot
	taken  time.Time
	closes int
	events map[logentry.StreamID]map[uint64][]byte
}

func (s *timedSnapshot) Taken() time.Time { return s.taken }

func (s *timedSnapshot) Close() error {
	s.closes++
	return nil
}

func (s *timedSnapshot) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	if e, ok := s.events[id][pos]; ok {
		return e, nil
	}
	return nil, errors.New("event not found")
}

// TestLiveSnapshotGuardsAllReadsBeforeOCC verifies that every guarded read
// and mutating entry point fails immediately on snapshot expiry (including
// shared-snapshot expiry) and request context cancellation without needing a
// prior CheckLive call, and that Tx.Get records zero OCC reads on failure.
func TestLiveSnapshotGuardsAllReadsBeforeOCC(t *testing.T) {
	sharedTbl := catalog.NewTable(30)
	c1, _ := sharedTbl.AddColumn("id", types.Of(types.Int64))
	_ = sharedTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{c1})
	sharedTbl.Shared = true

	sharedKey, err := tablekey.TableRowKey(sharedTbl.ID, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	streamKey, err := streamkey.StreamEventPrefix(3, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	bm := bitmap.NewRoaring()
	bm.Add(1)
	cntMark := commitrequest.Mark{Key: []byte("cnt"), Value: commitrequest.Counter}
	descKey := catalog.DescriptorKey(sharedTbl.ID)
	descBytes := encodeTableDesc(t, sharedTbl)
	rng := stubRanges{span: keyspace.Span{Start: []byte("a"), End: []byte("z")}}

	type mode struct {
		name         string
		trip         func(local, shared *memSnapshot, cancel context.CancelFunc)
		wantErr      error
		wantSnapshot bool
	}
	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	modes := []mode{
		{
			name:         "primary snapshot expired",
			trip:         func(local, _ *memSnapshot, _ context.CancelFunc) { local.expired = expired },
			wantSnapshot: true,
		},
		{
			name:         "shared snapshot expired",
			trip:         func(_, shared *memSnapshot, _ context.CancelFunc) { shared.expired = expired },
			wantSnapshot: true,
		},
		{
			name:    "context canceled",
			trip:    func(_, _ *memSnapshot, cancel context.CancelFunc) { cancel() },
			wantErr: context.Canceled,
		},
	}

	assertErr := func(t *testing.T, label string, m mode, err error) {
		t.Helper()
		if m.wantSnapshot {
			wantReason(t, label, err, reasons.SnapshotExpired)
			return
		}
		if !errors.Is(err, m.wantErr) {
			t.Errorf("%s: got %v, want %v", label, err, m.wantErr)
		}
	}

	type op struct {
		name string
		run  func(tx *Tx) error
	}
	ops := []op{
		{"Get local", func(tx *Tx) error { _, _, err := tx.Get(nil, []byte("k1")); return err }},
		{"Get shared", func(tx *Tx) error { _, _, err := tx.Get(nil, sharedKey); return err }},
		{"Lookup", func(tx *Tx) error { _, _, err := tx.Lookup([]byte("k1")); return err }},
		{"Columnar", func(tx *Tx) error { _, _, err := tx.Columnar(); return err }},
		{"ColumnarView", func(tx *Tx) error {
			_, _, err := tx.ColumnarView(sharedTbl.ID, keyspace.NoTenant())
			return err
		}},
		{"ColumnarView after wroteCatalog", func(tx *Tx) error {
			if err := tx.Put(catalog.DescriptorKey(99), descBytes); err != nil {
				return err
			}
			_, _, err := tx.ColumnarView(sharedTbl.ID, keyspace.NoTenant())
			return err
		}},
		{"Projected", func(tx *Tx) error { _, err := tx.Projected(sharedTbl.ID); return err }},
		{"Cursor", func(tx *Tx) error { _, err := tx.Cursor(); return err }},
		{"Scan", func(tx *Tx) error {
			return tx.Scan(nil, []byte("a"), []byte("z"), func(_, _ []byte) error { return nil })
		}},
		{"ScanReverse", func(tx *Tx) error {
			return tx.ScanReverse(nil, []byte("a"), []byte("z"), func(_, _ []byte) error { return nil })
		}},
		{"LookupRange", func(tx *Tx) error {
			return tx.LookupRange([]byte("a"), []byte("z"), func(_, _ []byte) error { return nil })
		}},
		{"LookupRangeReverse", func(tx *Tx) error {
			return tx.LookupRangeReverse([]byte("a"), []byte("z"), func(_, _ []byte) error { return nil })
		}},
		{"RecordReadRange", func(tx *Tx) error { return tx.RecordReadRange(nil, []byte("a"), []byte("z")) }},
		{"RecordReadKey", func(tx *Tx) error { return tx.RecordReadKey(nil, []byte("k1")) }},
		{"RecordReadReverseBitmap", func(tx *Tx) error {
			return tx.RecordReadReverseBitmap(nil, sharedTbl.ID, 1, keyspace.NoTenant(), bm)
		}},
		{"StreamEvent", func(tx *Tx) error { _, err := tx.StreamEvent(streamKey, 5); return err }},
		{"StreamEventAt", func(tx *Tx) error { _, err := tx.StreamEventAt(3, streamKey, 5); return err }},
		{"CatalogBytes", func(tx *Tx) error { _, err := tx.CatalogBytes(); return err }},
		{"TenantTypes", func(tx *Tx) error { _, err := tx.TenantTypes(); return err }},
		{"Catalog.Name", func(tx *Tx) error { _, _, err := tx.Catalog().Name(1, "t"); return err }},
		{"Catalog.Descriptor", func(tx *Tx) error { _, _, err := tx.Catalog().Descriptor(sharedTbl.ID); return err }},
		{"SnapshotCatalog.Name", func(tx *Tx) error { _, _, err := tx.SnapshotCatalog().Name(1, "t"); return err }},
		{"SnapshotCatalog.Descriptor", func(tx *Tx) error {
			_, _, err := tx.SnapshotCatalog().Descriptor(sharedTbl.ID)
			return err
		}},
		{"TakeNumber", func(tx *Tx) error { _, err := tx.TakeNumber(cntMark, 100); return err }},
		{"RaiseCounter", func(tx *Tx) error { return tx.RaiseCounter(cntMark, 100, 1) }},
		{"RaiseOnCommit", func(tx *Tx) error { return tx.RaiseOnCommit(cntMark, 100, 1) }},
		{"TakeRowID", func(tx *Tx) error { _, err := tx.TakeRowID(sharedTbl.ID, keyspace.NoTenant()); return err }},
		{"DeleteRange", func(tx *Tx) error { return tx.DeleteRange([]byte("a"), opt.Some([]byte("z"))) }},
		{"DeleteRanges", func(tx *Tx) error { return tx.DeleteRanges(rng) }},
		{"SetBitmapBit", func(tx *Tx) error { return tx.SetBitmapBit([]byte("bm0"), 1) }},
		{"ClearBitmapBit", func(tx *Tx) error { return tx.ClearBitmapBit([]byte("bm0"), 1) }},
	}

	tn, _ := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant ID")
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			for _, tc := range ops {
				t.Run(tc.name, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					local := newSnapshot(10, "k1", "v1", string(descKey), string(descBytes))
					shared := newSnapshot(20, string(sharedKey), "sv1")
					colSnap := columnarSnapshot{memSnapshot: local, cr: fakeColumnar{}}
					req := account.NewRequest(ctx, tn, account.User)
					tx := NewWithShared(colSnap, shared, &counter{}, req)
					defer func() { _ = tx.Close() }()

					// For the wroteCatalog case, perform the Put while still live.
					if tc.name == "ColumnarView after wroteCatalog" {
						if err := tx.Put(catalog.DescriptorKey(99), descBytes); err != nil {
							t.Fatal(err)
						}
					}
					// Reset read counters right before tripping liveness.
					local.gets, shared.gets = 0, 0
					m.trip(local, shared, cancel)
					if tc.name == "ColumnarView after wroteCatalog" {
						_, _, err := tx.ColumnarView(sharedTbl.ID, keyspace.NoTenant())
						assertErr(t, tc.name, m, err)
						return
					}
					err := tc.run(tx)
					assertErr(t, tc.name, m, err)
					if len(tx.Reads()) != 0 || tx.Account().ReadRecord() != 0 {
						t.Errorf("%s recorded %d reads (%d bytes), want 0", tc.name, len(tx.Reads()), tx.Account().ReadRecord())
					}
					if local.gets != 0 || shared.gets != 0 {
						t.Errorf("%s read snapshots (local=%d shared=%d), want (0, 0)", tc.name, local.gets, shared.gets)
					}
				})
			}
		})
	}
}

// TestLiveSnapshotLeavesMetadataCloseRequestAndBuildAgainUnguarded verifies
// that Time, CatalogVersion, snapshot LSN, Close, post-step Request (both
// normal and idempotency-only), and BuildAgain with bitmap edits succeed after
// snapshot expiry and context cancellation.
func TestLiveSnapshotLeavesMetadataCloseRequestAndBuildAgainUnguarded(t *testing.T) {
	taken := time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)
	tblDesc := definition(t, 7, 1)
	cat := catalog.NewVersions().Take(5)
	streamBytes, err := catalog.EncodeDescriptor(catalog.NewStream(3))
	if err != nil {
		t.Fatal(err)
	}
	mem := newSnapshot(12, append([]string{"k1", "v1", string(catalog.DescriptorKey(3)), string(streamBytes)}, tblDesc...)...)
	mem.catalog = cat
	snap := &timedSnapshot{memSnapshot: mem, taken: taken, events: map[logentry.StreamID]map[uint64][]byte{}}

	ctx, cancel := context.WithCancel(t.Context())
	tx := New(snap, &counter{}, account.NewRequest(ctx, tenant.Key{}, account.User))
	tab := catalog.NewTable(7)
	if _, err := tab.AddColumn("c1", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tab.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutRow(shapeKey([]byte("r"), 1), []byte("v"), shapeRows{def: tab}); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetBitmapBit([]byte("bm0"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, 10); err != nil {
		t.Fatal(err)
	}

	mem.expired = dberr.New(reasons.SnapshotExpired, "snapshot expired")
	cancel()

	if got := tx.Time(); !got.Equal(taken) {
		t.Errorf("Time() = %v, want %v", got, taken)
	}
	if got := tx.CatalogVersion(); got != 5 {
		t.Errorf("CatalogVersion() = %d, want 5", got)
	}
	if got := tx.snapshot.lsn(); got != 12 {
		t.Errorf("snapshot.lsn() = %d, want 12", got)
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil || req.Snapshot != 12 || req.BaseCatalogVersion != 5 {
		t.Fatalf("Request() = (%+v, %v, %v), want snapshot 12 base catalog 5", req, failure, err)
	}
	if err := tx.Close(); err != nil || snap.closes != 1 {
		t.Fatalf("Close() = %v (closes=%d), want nil (closes=1)", err, snap.closes)
	}
	// BuildAgain runs after Close with a fresh State and may rebuild bitmap edits.
	later := newSnapshot(15, append([]string{string(catalog.DescriptorKey(3)), string(streamBytes)}, definition(t, 7, 2)...)...)
	if _, err := tx.BuildAgain(req, later, catalog.NewVersions().Take(6), bitmapRebuildBuilder{chunkKey: []byte("bm1")}); err != nil {
		t.Fatalf("BuildAgain after Close and expiry = %v, want nil", err)
	}

	// Idempotency-only Request also succeeds after expiry and cancellation.
	mem2 := newSnapshot(22)
	mem2.catalog = catalog.NewVersions().Take(9)
	ctx2, cancel2 := context.WithCancel(t.Context())
	tx2 := New(mem2, &counter{}, account.NewRequest(ctx2, tenant.Key{}, account.User))
	if err := tx2.Record(commitrequest.Mark{Key: []byte("idem"), Value: commitrequest.LeaderTime}, nil); err != nil {
		t.Fatal(err)
	}
	mem2.expired = dberr.New(reasons.SnapshotExpired, "snapshot expired")
	cancel2()
	req2, failure2, err2 := tx2.Request()
	if err2 != nil || failure2 != nil || req2.Snapshot != 22 || req2.BaseCatalogVersion != 9 {
		t.Fatalf("onlyRecord Request() = (%+v, %v, %v), want snapshot 22 base catalog 9", req2, failure2, err2)
	}
	if err := tx2.Close(); err != nil {
		t.Fatalf("tx2.Close() = %v, want nil", err)
	}
}
