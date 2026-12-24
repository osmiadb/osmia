//go:build osmiatest

package watchreg

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func testWatchID(n uint64) ids.WatchID {
	var b [ids.WatchIDSize]byte
	binary.BigEndian.PutUint64(b[8:], n)
	id, err := ids.WatchIDFromBytes(b[:])
	if err != nil {
		panic(err)
	}
	return id
}

func testPrincipal(t *testing.T) authz.Principal {
	t.Helper()
	role, err := authz.ParseRoleName("reader")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_alpha")
	if err != nil {
		t.Fatal(err)
	}
	cred, err := authz.NewStaticTokenCredential(7, tokName, 1)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{role},
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func testTenantSpec(t *testing.T, id string, tok fencetoken.Digest) TenantSpec {
	t.Helper()
	tk, err := tenant.Parse(1, id, "test")
	if err != nil {
		t.Fatal(err)
	}
	typeIdent, err := authz.ParseIssuerName("public")
	if err != nil {
		t.Fatal(err)
	}
	return TenantSpec{
		Key:        tk,
		TypeName:   dberr.IdentOf(typeIdent),
		FenceKey:   keyspace.ForTenant(1, id),
		FenceToken: tok,
	}
}

func testFenceToken(t *testing.T, seed byte) fencetoken.Digest {
	t.Helper()
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{seed}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	d, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func keyOf(prefix string, i int) []byte {
	return fmt.Appendf(nil, "%s/%06d", prefix, i)
}

func newTestReg() *Registry {
	return New(Config{
		Shards: []ShardInit{
			{ID: "meta", Pos: Pos{LSN: 1, CatalogVersion: 1, ShardMapEpoch: 1}},
			{ID: "global", Pos: Pos{LSN: 10, CatalogVersion: 2, ShardMapEpoch: 1}},
			{ID: "shard_1", Pos: Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1}},
			{ID: "shard_2", Pos: Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1}},
		},
		RefLSN:            10,
		RefCatalogVersion: 2,
	})
}

func TestReserveSlotEnforcesMaxWatchesAndIdempotentRelease(t *testing.T) {
	r := newTestReg()
	releases := make([]func(), 0, MaxWatches)
	for i := range MaxWatches {
		rel, err := r.ReserveSlot()
		if err != nil {
			t.Fatalf("ReserveSlot(%d): %v", i, err)
		}
		releases = append(releases, rel)
	}
	if _, err := r.ReserveSlot(); err == nil {
		t.Fatal("ReserveSlot past MaxWatches succeeded, want SERVER_BUSY")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.ServerBusy {
		t.Fatalf("ReserveSlot error = %v, want SERVER_BUSY", err)
	} else if lim, lok := de.Value(reasons.MetadataLimit); !lok || lim != "watches_in_progress" {
		t.Fatalf("ReserveSlot metadata limit = (%q, %t), want watches_in_progress", lim, lok)
	}

	// Double-releasing the first slot must decrement reserved exactly once.
	releases[0]()
	releases[0]()
	if got := r.ReservedCount(); got != MaxWatches-1 {
		t.Fatalf("ReservedCount after double release = %d, want %d", got, MaxWatches-1)
	}
	rel, err := r.ReserveSlot()
	if err != nil {
		t.Fatalf("ReserveSlot after releasing one slot: %v", err)
	}
	h, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:          testWatchID(1),
		ShardID:     "shard_1",
		BasePos:     Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		Principal:   testPrincipal(t),
		ReleaseSlot: rel,
	})
	if err != nil {
		t.Fatalf("RegisterProvisional: %v", err)
	}
	h.Close()
	rel() // idempotent with Handle.Close
	if got := r.ReservedCount(); got != MaxWatches-1 {
		t.Fatalf("ReservedCount after Handle.Close + rel = %d, want %d", got, MaxWatches-1)
	}
	for _, fn := range releases[1:] {
		fn()
	}
	if got := r.ReservedCount(); got != 0 {
		t.Fatalf("ReservedCount after releasing all = %d, want 0", got)
	}
}

func TestRegisterProvisionalWaitsForBasePosAndCancelsCleanly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTestReg()
		// 1. Wait on shard LSN, CatalogVersion, and RefLSN (ReadsShared = true).
		base := Pos{LSN: 8, RefLSN: opt.Some(logentry.LSN(12)), CatalogVersion: 4, ShardMapEpoch: 1}
		waiterReady := make(chan struct{}, 1)
		r.SetWaiterRegisteredHook(func(ids.ShardID, Pos) {
			select {
			case waiterReady <- struct{}{}:
			default:
			}
		})
		done := make(chan Pos, 1)
		var regErr error
		var handle *Handle
		workers := testworkers.Start(1, func(int) error {
			var wReg Pos
			handle, wReg, regErr = r.RegisterProvisional(t.Context(), Spec{
				ID:          testWatchID(10),
				ShardID:     "shard_1",
				BasePos:     base,
				ReadsShared: true,
				LocalReads:  []commitrequest.Range{commitrequest.Point([]byte("k1"))},
				Principal:   testPrincipal(t),
			})
			done <- wReg
			return nil
		})
		<-waiterReady
		r.OnShardApplied("shard_1", Pos{LSN: 8, CatalogVersion: 3, ShardMapEpoch: 1}, nil)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("RegisterProvisional returned before CatalogVersion and RefLSN caught up")
		default:
		}
		r.OnShardApplied("shard_1", Pos{LSN: 8, CatalogVersion: 4, ShardMapEpoch: 1}, nil)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("RegisterProvisional returned before RefLSN caught up")
		default:
		}
		r.OnRefApplied(12, 4, nil)
		wReg := <-done
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if regErr != nil {
			t.Fatalf("RegisterProvisional: %v", regErr)
		}
		if wReg.LSN < 8 || wReg.CatalogVersion < 4 || wReg.RefLSN != opt.Some(logentry.LSN(12)) {
			t.Fatalf("W_reg = %+v, want LSN>=8 Catalog>=4 RefLSN=12", wReg)
		}
		handle.Close()

		// 2. Non-shared watch with BasePos.RefLSN set still waits on RefLSN.
		done2 := make(chan Pos, 1)
		w2 := testworkers.Start(1, func(int) error {
			h, p, err := r.RegisterProvisional(t.Context(), Spec{
				ID:        testWatchID(11),
				ShardID:   "shard_1",
				BasePos:   Pos{LSN: 8, RefLSN: opt.Some(logentry.LSN(15)), CatalogVersion: 4, ShardMapEpoch: 1},
				Principal: testPrincipal(t),
			})
			if err != nil {
				return err
			}
			h.Close()
			done2 <- p
			return nil
		})
		<-waiterReady
		select {
		case <-done2:
			t.Fatal("RegisterProvisional returned before BasePos.RefLSN caught up")
		default:
		}
		r.OnRefApplied(15, 4, nil)
		if err := w2.Wait(); err != nil {
			t.Fatal(err)
		}
		if got := <-done2; got.RefLSN != opt.Some(logentry.LSN(15)) {
			t.Fatalf("W_reg.RefLSN = %+v, want 15", got.RefLSN)
		}

		// 3. Context cancellation cleans up waiter entry without leaking.
		ctx, cancel := context.WithCancel(t.Context())
		errCh := make(chan error, 1)
		w3 := testworkers.Start(1, func(int) error {
			_, _, err := r.RegisterProvisional(ctx, Spec{
				ID:        testWatchID(12),
				ShardID:   "shard_1",
				BasePos:   Pos{LSN: 99, CatalogVersion: 4, ShardMapEpoch: 1},
				Principal: testPrincipal(t),
			})
			errCh <- err
			return nil
		})
		<-waiterReady
		if got := r.WaiterCount(); got != 1 {
			t.Fatalf("WaiterCount while blocked = %d, want 1", got)
		}
		cancel()
		if err := w3.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("RegisterProvisional canceled err = %v, want context.Canceled", err)
		}
		if got := r.WaiterCount(); got != 0 {
			t.Fatalf("WaiterCount after cancel = %d, want 0", got)
		}
	})
}

func TestRegisterProvisionalForcedInterleavingsZeroLostInvalidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTestReg()
		key := []byte("tbl/row/1")

		// Interleaving A: OnShardApplied(6) runs Step 3 before RegisterProvisional
		// acquires mu. W_reg must be 6 (>= base 5), and apply 7 wakes the watch.
		enterReg := make(chan struct{})
		releaseReg := make(chan struct{})
		r.SetBeforeRegisterLockHook(func(_ ids.ShardID, base Pos) {
			if base.LSN == 5 {
				close(enterReg)
				<-releaseReg
			}
		})
		var hA *Handle
		var posA Pos
		wA := testworkers.Start(1, func(int) error {
			var err error
			hA, posA, err = r.RegisterProvisional(t.Context(), Spec{
				ID:         testWatchID(21),
				ShardID:    "shard_1",
				BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
				LocalReads: []commitrequest.Range{commitrequest.Point(key)},
				Principal:  testPrincipal(t),
			})
			return err
		})
		<-enterReg
		r.OnShardApplied("shard_1", Pos{LSN: 6, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(key)})
		close(releaseReg)
		if err := wA.Wait(); err != nil {
			t.Fatal(err)
		}
		if posA.LSN != 6 {
			t.Fatalf("Interleaving A W_reg.LSN = %d, want 6", posA.LSN)
		}
		r.OnShardApplied("shard_1", Pos{LSN: 7, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(key)})
		evA := <-hA.Wake()
		if _, ok := evA.Outcome.(OutcomeChanged); !ok || evA.Pos.LSN != 7 {
			t.Fatalf("Interleaving A WakeEvent = %+v, want OutcomeChanged at LSN 7", evA)
		}
		hA.Close()

		// Interleaving B: RegisterProvisional(base=8) waits while OnShardApplied(8)
		// is paused before acquiring mu. Watch must wake only after apply 8 runs,
		// receive W_reg=8, and still be invalidated by apply 9 (or before Promote).
		r.SetBeforeRegisterLockHook(nil)
		applyPaused := make(chan struct{})
		releaseApply := make(chan struct{})
		r.SetBeforeApplyLockHook(func(_ ids.ShardID, lsn logentry.LSN) {
			if lsn == 8 {
				close(applyPaused)
				<-releaseApply
			}
		})
		waiterUp := make(chan struct{}, 1)
		r.SetWaiterRegisteredHook(func(_ ids.ShardID, base Pos) {
			if base.LSN == 8 {
				select {
				case waiterUp <- struct{}{}:
				default:
				}
			}
		})
		applyDone := make(chan struct{})
		wApply := testworkers.Start(1, func(int) error {
			r.OnShardApplied("shard_1", Pos{LSN: 8, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(key)})
			close(applyDone)
			return nil
		})
		<-applyPaused
		var hB *Handle
		var posB Pos
		wB := testworkers.Start(1, func(int) error {
			var err error
			hB, posB, err = r.RegisterProvisional(t.Context(), Spec{
				ID:              testWatchID(22),
				ShardID:         "shard_1",
				BasePos:         Pos{LSN: 8, CatalogVersion: 2, ShardMapEpoch: 1},
				LocalReads:      []commitrequest.Range{commitrequest.Point(key)},
				ReadRecordBytes: 64,
				Principal:       testPrincipal(t),
			})
			return err
		})
		<-waiterUp
		close(releaseApply)
		<-applyDone
		if err := wApply.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := wB.Wait(); err != nil {
			t.Fatal(err)
		}
		if posB.LSN != 8 {
			t.Fatalf("Interleaving B W_reg.LSN = %d, want 8", posB.LSN)
		}
		// Invalidate before Promote: Promote must return false and emit no metric/snapshot row.
		r.OnShardApplied("shard_1", Pos{LSN: 9, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(key)})
		if hB.Promote() {
			t.Fatal("Promote succeeded after provisional watch was invalidated")
		}
		if rows := r.Snapshot("n1"); len(rows) != 0 {
			t.Fatalf("Snapshot after pre-Promote invalidation = %+v, want empty", rows)
		}
		ms := r.MetricsSnapshot()
		for _, sh := range ms.Shards {
			if sh.Active != 0 || sh.ReadRecordBytes != 0 {
				t.Fatalf("MetricsSnapshot shard %q leaked counts: %+v", sh.ShardID, sh)
			}
		}
		if len(ms.Events) != 0 {
			t.Fatalf("MetricsSnapshot events counted unpromoted watch: %+v", ms.Events)
		}
		hB.Close()
	})
}

func TestIntervalTreeMatchesReferenceModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(34, 2201))
	r := newTestReg()
	prefix, err := tablekey.BitmapReversePrefix(7, 2, keyspace.ForTenant(1, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	type modelEntry struct {
		id     ids.WatchID
		handle *Handle
		ranges []commitrequest.Range
	}
	model := map[ids.WatchID]*modelEntry{}
	var nextID uint64 = 100

	randKey := func() []byte {
		return fmt.Appendf(nil, "k%02d", rng.IntN(40))
	}
	randRange := func() commitrequest.Range {
		switch rng.IntN(4) {
		case 0:
			return commitrequest.Point(randKey())
		case 1:
			a, b := randKey(), randKey()
			if bytes.Compare(a, b) > 0 {
				a, b = b, a
			}
			if bytes.Equal(a, b) {
				return commitrequest.Point(a)
			}
			return commitrequest.Range{Lower: a, Upper: b}
		case 2:
			return commitrequest.Range{Lower: randKey(), Upper: nil}
		default:
			bm := bitmap.NewRoaring()
			for range 1 + rng.IntN(4) {
				bm.Add(uint64(rng.IntN(30)))
			}
			return commitrequest.ReverseRead(prefix, bm)
		}
	}
	overlaps := func(a, b commitrequest.Range) bool {
		if a.ReverseRows != nil {
			if isPointRange(keyRange{Lower: b.Lower, Upper: b.Upper}) {
				if len(b.Lower) < len(a.ReversePrefix) || !bytes.HasPrefix(b.Lower, a.ReversePrefix) {
					return false
				}
				rid, ok := tablekey.DecodeBitmapReverseSuffix(b.Lower[len(a.ReversePrefix):])
				return ok && a.ReverseRows.Contains(uint64(rid))
			}
			lo, hi, ok := tablekey.BitmapReverseRowRange(a.ReversePrefix, b.Lower, b.Upper)
			return ok && a.ReverseRows.HasAnyInRange(uint64(lo), uint64(hi))
		}
		if a.Upper != nil && bytes.Compare(a.Upper, b.Lower) <= 0 {
			return false
		}
		if b.Upper != nil && bytes.Compare(b.Upper, a.Lower) <= 0 {
			return false
		}
		return true
	}

	var lsn logentry.LSN = 5
	for step := range 200 {
		// Insert 1-2 watches (occasionally sharing exact duplicate ranges).
		for range 1 + rng.IntN(2) {
			nextID++
			id := testWatchID(nextID)
			var rs []commitrequest.Range
			if len(model) > 0 && rng.IntN(3) == 0 {
				for _, m := range model {
					rs = slices.Clone(m.ranges)
					break
				}
			} else {
				for range 1 + rng.IntN(3) {
					rs = append(rs, randRange())
				}
			}
			h, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:         id,
				ShardID:    "shard_1",
				BasePos:    Pos{LSN: lsn, CatalogVersion: 2, ShardMapEpoch: 1},
				LocalReads: rs,
				Principal:  testPrincipal(t),
			})
			if err != nil {
				t.Fatalf("step %d RegisterProvisional: %v", step, err)
			}
			h.Promote()
			model[id] = &modelEntry{id: id, handle: h, ranges: rs}
		}

		// Randomly close one watch to exercise bucket unlink and B-Tree rebalance.
		if len(model) > 5 && rng.IntN(2) == 0 {
			for id, m := range model {
				m.handle.Close()
				delete(model, id)
				break
			}
		}

		// Fire a point or range write (sometimes a reverse row key).
		var write commitrequest.Range
		switch rng.IntN(3) {
		case 0:
			write = commitrequest.Point(randKey())
		case 1:
			a, b := randKey(), randKey()
			if bytes.Compare(a, b) > 0 {
				a, b = b, a
			}
			if bytes.Equal(a, b) {
				b = append(bytes.Clone(a), 0)
			}
			write = commitrequest.Range{Lower: a, Upper: b}
		default:
			row := ids.RowID(rng.IntN(30))
			span := tablekey.BitmapReverseRowSpan(prefix, row, row)
			if rng.IntN(2) == 0 {
				write = commitrequest.Range{Lower: span.Start, Upper: span.End}
			} else {
				hi := row + ids.RowID(1+rng.IntN(5))
				span = tablekey.BitmapReverseRowSpan(prefix, row, hi)
				write = commitrequest.Range{Lower: span.Start, Upper: span.End}
			}
		}
		lsn++
		r.OnShardApplied("shard_1", Pos{LSN: lsn, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{write})

		for id, m := range model {
			wantHit := slices.ContainsFunc(m.ranges, func(wr commitrequest.Range) bool { return overlaps(wr, write) })
			select {
			case <-m.handle.Wake():
				if !wantHit {
					t.Fatalf("step %d: watch %s fired falsely for write [%x, %x)", step, id, write.Lower, write.Upper)
				}
				delete(model, id)
			default:
				if wantHit {
					t.Fatalf("step %d: watch %s missed write [%x, %x)", step, id, write.Lower, write.Upper)
				}
			}
		}
	}
	for _, m := range model {
		m.handle.Close()
	}
	if got := r.TreeBucketCount("shard_1"); got != 0 {
		t.Fatalf("TreeBucketCount after closing all = %d, want 0", got)
	}
}

func TestTenThousandWatchesBTreePruningAndSharedBucket(t *testing.T) {
	// 1. 10,000 disjoint point watches: single write visits O(log I) nodes.
	r := newTestReg()
	handles := make([]*Handle, MaxWatches)
	for i := range MaxWatches {
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:              testWatchID(uint64(i + 1)),
			ShardID:         "shard_1",
			BasePos:         Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads:      []commitrequest.Range{commitrequest.Point(keyOf("pt", i))},
			ReadRecordBytes: 16,
			Principal:       testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional(%d): %v", i, err)
		}
		h.Promote()
		handles[i] = h
	}
	r.OnShardApplied("shard_1", Pos{LSN: 6, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(keyOf("pt", 5000))})
	if visits := r.LastMatchVisits(); visits > 20 {
		t.Fatalf("10,000 disjoint point watches visited %d nodes, want <= 20", visits)
	}
	select {
	case <-handles[5000].Wake():
	default:
		t.Fatal("target point watch 5000 did not wake")
	}
	for i, h := range handles {
		if i == 5000 {
			continue
		}
		h.Close()
	}
	if got := r.TreeBucketCount("shard_1"); got != 0 {
		t.Fatalf("TreeBucketCount after cleanup = %d, want 0", got)
	}

	// 2. 10,000 disjoint span watches: maxEnd pruning visits O(log I) nodes.
	for i := range MaxWatches {
		lo := keyOf("sp", i*2)
		hi := keyOf("sp", i*2+1)
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(uint64(MaxWatches + i + 1)),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 6, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{{Lower: lo, Upper: hi}},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional span %d: %v", i, err)
		}
		h.Promote()
		handles[i] = h
	}
	r.OnShardApplied("shard_1", Pos{LSN: 7, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{{Lower: keyOf("sp", 14000), Upper: keyOf("sp", 14001)}})
	if visits := r.LastMatchVisits(); visits > 20 {
		t.Fatalf("10,000 disjoint span watches visited %d nodes, want <= 20", visits)
	}
	for i, h := range handles {
		if i == 7000 {
			select {
			case <-h.Wake():
			default:
				t.Fatal("target span watch 7000 did not wake")
			}
			continue
		}
		h.Close()
	}

	// 3. 10,000 watches sharing one exact point key all fire once and empty the tree.
	sharedKey := []byte("hot/key")
	for i := range MaxWatches {
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(uint64(2*MaxWatches + i + 1)),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 7, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.Point(sharedKey)},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional shared %d: %v", i, err)
		}
		h.Promote()
		handles[i] = h
	}
	if got := r.TreeBucketCount("shard_1"); got != 1 {
		t.Fatalf("TreeBucketCount for 10,000 identical watches = %d, want 1", got)
	}
	r.OnShardApplied("shard_1", Pos{LSN: 8, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(sharedKey)})
	for i, h := range handles {
		select {
		case ev := <-h.Wake():
			if _, ok := ev.Outcome.(OutcomeChanged); !ok {
				t.Fatalf("watch %d outcome = %T, want OutcomeChanged", i, ev.Outcome)
			}
		default:
			t.Fatalf("shared watch %d did not wake", i)
		}
	}
	if got := r.TreeBucketCount("shard_1"); got != 0 {
		t.Fatalf("TreeBucketCount after firing shared bucket = %d, want 0", got)
	}
}

func TestCatalogPrioritySnapshotRestoreAndMetrics(t *testing.T) {
	r := newTestReg()
	rowKey := []byte("tbl/row/1")
	descKey := append(keys.Descriptor.Tag(), 0, 0, 0, 0, 0, 0, 0, 9)
	hCat, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:              testWatchID(30),
		ShardID:         "shard_1",
		BasePos:         Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads:      []commitrequest.Range{commitrequest.Point(rowKey), commitrequest.Point(descKey)},
		ReadRecordBytes: 128,
		Principal:       testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hCat.Promote()

	// Single entry carries data write before catalog write: catalog_changed must win.
	r.OnShardApplied("shard_1", Pos{LSN: 6, CatalogVersion: 3, ShardMapEpoch: 1}, []commitrequest.Range{
		commitrequest.Point(rowKey),
		commitrequest.Point(descKey),
	})
	ev := <-hCat.Wake()
	if _, ok := ev.Outcome.(OutcomeCatalogChanged); !ok {
		t.Fatalf("combined data+catalog write outcome = %T, want OutcomeCatalogChanged", ev.Outcome)
	}

	// Snapshot restore with refRestored=true wakes shard_1 shared watch and
	// global watch, leaving shard_2 non-shared watch alive.
	hShared, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:              testWatchID(31),
		ShardID:         "shard_1",
		BasePos:         Pos{LSN: 6, RefLSN: opt.Some(logentry.LSN(10)), CatalogVersion: 3, ShardMapEpoch: 1},
		ReadsShared:     true,
		SharedReads:     []commitrequest.Range{commitrequest.Point([]byte("shared/1"))},
		ReadRecordBytes: 64,
		Principal:       testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hShared.Promote()
	hGlobal, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:         testWatchID(32),
		ShardID:    "global",
		BasePos:    Pos{LSN: 10, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads: []commitrequest.Range{commitrequest.Point([]byte("g/1"))},
		Principal:  testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hGlobal.Promote()
	hOther, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:         testWatchID(33),
		ShardID:    "shard_2",
		BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads: []commitrequest.Range{commitrequest.Point([]byte("o/1"))},
		Principal:  testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hOther.Promote()

	r.OnSnapshotRestored("global", Pos{LSN: 20, RefLSN: opt.Some(logentry.LSN(20)), CatalogVersion: 5, ShardMapEpoch: 1}, true)
	for name, h := range map[string]*Handle{"shared": hShared, "global": hGlobal} {
		select {
		case ev := <-h.Wake():
			if _, ok := ev.Outcome.(OutcomeSnapshotRestored); !ok {
				t.Fatalf("%s watch outcome = %T, want OutcomeSnapshotRestored", name, ev.Outcome)
			}
		default:
			t.Fatalf("%s watch did not wake on global snapshot restore", name)
		}
	}
	select {
	case ev := <-hOther.Wake():
		t.Fatalf("unrelated shard_2 watch woke on global snapshot restore: %+v", ev)
	default:
	}
	r.RecordEvent("shard_2", OutcomeHistoryOverflow{})
	hOther.Close()

	ms := r.MetricsSnapshot()
	for _, s := range ms.Shards {
		if s.Active != 0 || s.ReadRecordBytes != 0 {
			t.Fatalf("gauge leak on %q: %+v", s.ShardID, s)
		}
	}
	counts := map[string]uint64{}
	for _, e := range ms.Events {
		counts[string(e.ShardID)+":"+e.Outcome] = e.Count
	}
	if counts["shard_1:catalog_changed"] != 1 || counts["shard_1:snapshot_restored"] != 1 || counts["global:snapshot_restored"] != 1 || counts["shard_2:history_overflow"] != 1 {
		t.Fatalf("unexpected event metrics: %v", counts)
	}
}

func TestFenceTransitionsEvictAfterUnlock(t *testing.T) {
	r := New(Config{
		Shards: []ShardInit{
			{ID: "shard_1", Pos: Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1}},
		},
		FormatFenceErr: func(tn tenant.Key, rej *commitrequest.FenceRejected) error {
			if rej.Fenced {
				return dberr.New(
					reasons.TenantFenced,
					"the tenant is fenced, so the watch requires the matching fence_token; send it again after UNFENCE TENANT",
					dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(tn)),
					dberr.FieldIdent(reasons.MetadataFenceId, dberr.IdentOf(fencetoken.NewFenceID(rej.FenceID))),
				)
			}
			return dberr.New(
				reasons.TenantFenced,
				"the tenant is not fenced with the fence_token of the watch; send it again without fence_token",
				dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(tn)),
			)
		},
	})
	tokA := testFenceToken(t, 1)
	tokB := testFenceToken(t, 2)
	fenceA := keyspace.TenantFence{FenceID: [16]byte{15: 0x0a}, TokenDigest: tokA.Sum()}
	fenceB := keyspace.TenantFence{FenceID: [16]byte{15: 0x0b}, TokenDigest: tokB.Sum()}
	kt := keyspace.ForTenant(1, "tenant-a")

	var mu sync.Mutex
	evicted := map[ids.WatchID]error{}
	register := func(id uint64, tok fencetoken.Digest) *Handle {
		wid := testWatchID(id)
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:        wid,
			ShardID:   "shard_1",
			BasePos:   Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			Tenant:    opt.Some(testTenantSpec(t, "tenant-a", tok)),
			Principal: testPrincipal(t),
			Evict: func(err error) {
				// Re-entering Snapshot and Kill proves Registry.mu is released before Evict runs.
				_ = r.Snapshot("n1")
				_ = r.Kill(wid)
				mu.Lock()
				evicted[wid] = err
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		h.Promote()
		return h
	}

	hNone := register(40, fencetoken.Digest{})
	hTokA := register(41, tokA)

	// 1. FENCE with tokA evicts tokenless watch (with fenceId) and keeps tokA watch.
	r.OnFenceApplied("shard_1", kt, opt.Some(fenceA))
	if err := evicted[hNone.ID()]; err == nil {
		t.Fatal("tokenless watch was not evicted by FENCE")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("evict error = %v, want TENANT_FENCED", err)
	} else if fid, ok := de.Value(reasons.MetadataFenceId); !ok || fid != fencetoken.NewFenceID(fenceA.FenceID).IdentName() {
		t.Fatalf("fenceId metadata = (%q, %t), want %s", fid, ok, fencetoken.NewFenceID(fenceA.FenceID).IdentName())
	}
	if _, gone := evicted[hTokA.ID()]; gone {
		t.Fatal("matching-token watch was evicted by FENCE")
	}

	// 2. REPLACE / FORCE with tokB evicts tokA watch and keeps tokB watch.
	hTokB := register(42, tokB)
	r.OnFenceApplied("shard_1", kt, opt.Some(fenceB))
	if _, ok := evicted[hTokA.ID()]; !ok {
		t.Fatal("old-token watch was not evicted by REPLACE/FORCE")
	}
	if _, gone := evicted[hTokB.ID()]; gone {
		t.Fatal("new-token watch was evicted by REPLACE/FORCE")
	}

	// 3. UNFENCE evicts tokB watch (without fenceId) and keeps tokenless watch.
	hNone2 := register(43, fencetoken.Digest{})
	r.OnFenceApplied("shard_1", kt, opt.None[keyspace.TenantFence]())
	if err := evicted[hTokB.ID()]; err == nil {
		t.Fatal("tokenized watch was not evicted by UNFENCE")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("UNFENCE evict error = %v, want TENANT_FENCED", err)
	} else if _, hasFID := de.Value(reasons.MetadataFenceId); hasFID {
		t.Fatal("UNFENCE evict error unexpectedly included fenceId")
	}
	if _, gone := evicted[hNone2.ID()]; gone {
		t.Fatal("tokenless watch was evicted by UNFENCE")
	}

	// 4. OnShardFencesReplaced evicts tokenless watch when replacement map fences its tenant.
	r.OnShardFencesReplaced("shard_1", map[keyspace.Tenant]keyspace.TenantFence{kt: fenceA})
	if _, ok := evicted[hNone2.ID()]; !ok {
		t.Fatal("OnShardFencesReplaced did not evict watch")
	}
}

func TestKillConvergesAtomicallyAgainstConcurrentWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTestReg()
		key := []byte("race/key")
		var lsn logentry.LSN = 5
		for i := range 64 {
			lsn++
			curLSN := lsn
			wid := testWatchID(uint64(500 + i))
			h, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:              wid,
				ShardID:         "shard_1",
				BasePos:         Pos{LSN: curLSN - 1, CatalogVersion: 2, ShardMapEpoch: 1},
				LocalReads:      []commitrequest.Range{commitrequest.Point(key)},
				ReadRecordBytes: 32,
				Principal:       testPrincipal(t),
			})
			if err != nil {
				t.Fatal(err)
			}
			h.Promote()

			gate := make(chan struct{})
			var killed atomic.Bool
			workers := testworkers.Start(2, func(idx int) error {
				<-gate
				if idx == 0 {
					killed.Store(r.Kill(wid))
				} else {
					r.OnShardApplied("shard_1", Pos{LSN: curLSN, CatalogVersion: 2, ShardMapEpoch: 1}, []commitrequest.Range{commitrequest.Point(key)})
				}
				return nil
			})
			close(gate)
			if err := workers.Wait(); err != nil {
				t.Fatal(err)
			}
			ev := <-h.Wake()
			switch ev.Outcome.(type) {
			case OutcomeKilled:
				if !killed.Load() {
					t.Fatalf("iter %d: got OutcomeKilled but Kill returned false", i)
				}
			case OutcomeChanged:
				if killed.Load() {
					t.Fatalf("iter %d: got OutcomeChanged but Kill returned true", i)
				}
			default:
				t.Fatalf("iter %d: unexpected outcome %T", i, ev.Outcome)
			}
			h.Close()
		}
		if got := r.TreeBucketCount("shard_1"); got != 0 {
			t.Fatalf("TreeBucketCount after kill race = %d, want 0", got)
		}
		for _, s := range r.MetricsSnapshot().Shards {
			if s.Active != 0 || s.ReadRecordBytes != 0 {
				t.Fatalf("gauge mismatch on %q: %+v", s.ShardID, s)
			}
		}
	})
}

func TestSnapshotSortingAndFields(t *testing.T) {
	r := newTestReg()
	t1 := time.Unix(100, 500) // truncates to 100.000000
	t2 := time.Unix(100, 900) // same microsecond as t1
	t0 := time.Unix(99, 0)

	tag, err := ids.ParseTag("checkout")
	if err != nil {
		t.Fatal(err)
	}
	add := func(id uint64, at time.Time, promote bool) *Handle {
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:                 testWatchID(id),
			ShardID:            "shard_1",
			BasePos:            Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			ReadsShared:        true,
			ReadRecordBytes:    48,
			Tenant:             opt.Some(testTenantSpec(t, "acme", fencetoken.Digest{})),
			Principal:          testPrincipal(t),
			Tag:                opt.Some(tag),
			StartedAt:          at,
			Fingerprint:        "fp-1",
			Statement:          "SELECT 1",
			StatementTruncated: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if promote {
			h.Promote()
		}
		return h
	}
	h2 := add(2, t2, true)
	h1 := add(1, t1, true)
	h0 := add(3, t0, true)
	hProv := add(4, t0, false)
	defer h2.Close()
	defer h1.Close()
	defer h0.Close()
	defer hProv.Close()

	rows := r.Snapshot("node-a")
	if len(rows) != 3 {
		t.Fatalf("Snapshot len = %d, want 3 (unpromoted omitted)", len(rows))
	}
	wantOrder := []ids.WatchID{testWatchID(3), testWatchID(1), testWatchID(2)}
	for i, want := range wantOrder {
		if rows[i].ID != want {
			t.Fatalf("Snapshot[%d].ID = %s, want %s", i, rows[i].ID, want)
		}
		if rows[i].NodeID != "node-a" || rows[i].ReadRecordBytes != 48 || !rows[i].ReadsShared || !rows[i].StatementTruncated {
			t.Fatalf("Snapshot[%d] fields mismatch: %+v", i, rows[i])
		}
		tokName, hasTok := rows[i].TokenName.Get()
		if !hasTok || tokName.String() != "tok_alpha" || len(rows[i].RoleNames) != 1 || rows[i].RoleNames[0].String() != "reader" {
			t.Fatalf("Snapshot[%d] principal mismatch: %+v", i, rows[i])
		}
	}
}

func TestBackgroundLifecycleWithExecutor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, vc)
		r := newTestReg()
		var h *Handle
		var err error
		h, _, err = r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(900),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.Point([]byte("bg/key"))},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatal(err)
		}
		h.Promote()

		applied := make(chan struct{})
		stage := ex.Stage("watchreg apply driver", func(ctx context.Context) error {
			r.OnShardApplied("shard_1", Pos{LSN: 6, CatalogVersion: 2, ShardMapEpoch: 1}, nil)
			r.OnRefApplied(11, 2, nil)
			close(applied)
			<-ctx.Done()
			return ctx.Err()
		}, func() <-chan struct{} {
			return applied
		})
		_ = background.Maintenance
		<-applied
		if err := stage.Stop(); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("stage.Stop: %v", err)
		}
		r.Close()
		ev := <-h.Wake()
		if _, ok := ev.Outcome.(OutcomeClosed); !ok {
			t.Fatalf("Close outcome = %T, want OutcomeClosed", ev.Outcome)
		}
		h.Close()
	})
}
