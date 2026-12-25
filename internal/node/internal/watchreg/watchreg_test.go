//go:build osmiatest

package watchreg

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
			{ID: "global", Pos: ShardPos{LSN: 10, CatalogVersion: 2}},
			{ID: "shard_1", Pos: ShardPos{LSN: 5, CatalogVersion: 2}},
			{ID: "shard_2", Pos: ShardPos{LSN: 5, CatalogVersion: 2}},
		},
		ShardMapEpoch:     1,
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
		r.OnShardApplied("shard_1", ShardPos{LSN: 8, CatalogVersion: 3}, nil)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("RegisterProvisional returned before CatalogVersion and RefLSN caught up")
		default:
		}
		r.OnShardApplied("shard_1", ShardPos{LSN: 8, CatalogVersion: 4}, nil)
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
		r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(key)})
		close(releaseReg)
		if err := wA.Wait(); err != nil {
			t.Fatal(err)
		}
		if posA.LSN != 6 {
			t.Fatalf("Interleaving A W_reg.LSN = %d, want 6", posA.LSN)
		}
		r.OnShardApplied("shard_1", ShardPos{LSN: 7, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(key)})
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
			r.OnShardApplied("shard_1", ShardPos{LSN: 8, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(key)})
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
		r.OnShardApplied("shard_1", ShardPos{LSN: 9, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(key)})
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
		r.OnShardApplied("shard_1", ShardPos{LSN: lsn, CatalogVersion: 2}, []commitrequest.Range{write})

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
	r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(keyOf("pt", 5000))})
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
	r.OnShardApplied("shard_1", ShardPos{LSN: 7, CatalogVersion: 2}, []commitrequest.Range{{Lower: keyOf("sp", 14000), Upper: keyOf("sp", 14001)}})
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
	r.OnShardApplied("shard_1", ShardPos{LSN: 8, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(sharedKey)})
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
	r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 3}, []commitrequest.Range{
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

	r.OnSnapshotRestored("global", ShardPos{LSN: 20, CatalogVersion: 5}, opt.Some(ShardPos{LSN: 20, CatalogVersion: 5}))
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
	r.RecordEvent("shard_1", OutcomeCatalogChanged{})
	r.RecordEvent("shard_1", OutcomeSnapshotRestored{})
	r.RecordEvent("global", OutcomeSnapshotRestored{})
	r.RecordEvent("shard_2", OutcomeHistoryOverflow{})
	r.RecordEvent("shard_2", OutcomeKilled{})
	r.RecordEvent("shard_2", OutcomeClosed{})
	r.RecordEvent("shard_2", OutcomeFenced{})
	hOther.Close()

	ms := r.MetricsSnapshot()
	for _, s := range ms.Shards {
		if s.Active != 0 || s.ReadRecordBytes != 0 {
			t.Fatalf("gauge leak on %q: %+v", s.ShardID, s)
		}
	}
	type evKey struct {
		shard   ids.ShardID
		outcome metrics.WatchOutcome
	}
	counts := map[evKey]uint64{}
	for _, e := range ms.Events {
		counts[evKey{e.ShardID, e.Outcome}] = e.Count
	}
	if len(counts) != 4 ||
		counts[evKey{"shard_1", metrics.WatchOutcomeCatalogChanged}] != 1 ||
		counts[evKey{"shard_1", metrics.WatchOutcomeSnapshotRestored}] != 1 ||
		counts[evKey{"global", metrics.WatchOutcomeSnapshotRestored}] != 1 ||
		counts[evKey{"shard_2", metrics.WatchOutcomeHistoryOverflow}] != 1 {
		t.Fatalf("unexpected event metrics: %v", counts)
	}
}

func TestDequeueDoesNotAutoIncrementEventsMetric(t *testing.T) {
	r := newTestReg()
	key := []byte("m/1")
	h, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:         testWatchID(34),
		ShardID:    "shard_1",
		BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads: []commitrequest.Range{commitrequest.Point(key)},
		Principal:  testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	h.Promote()
	r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(key)})
	<-h.Wake()
	if ms := r.MetricsSnapshot(); len(ms.Events) != 0 {
		t.Fatalf("dequeue auto-incremented osmia_watch_events_total: %+v", ms.Events)
	}
	h.Close()
	r.RecordEvent("shard_1", OutcomeChanged{})
	ms := r.MetricsSnapshot()
	if len(ms.Events) != 1 || ms.Events[0].Outcome != metrics.WatchOutcomeChanged || ms.Events[0].Count != 1 {
		t.Fatalf("RecordEvent metrics = %+v, want single changed=1", ms.Events)
	}
}

func TestShardMapEpochTrackingAndPosReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTestReg()
		r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 2}, nil)
		r.OnShardMapEpoch(2)

		// (a) Older-epoch base with higher LSN returns immediately without deadlocking.
		hA, posA, err := r.RegisterProvisional(t.Context(), Spec{
			ID:        testWatchID(60),
			ShardID:   "shard_1",
			BasePos:   Pos{LSN: 1000, CatalogVersion: 2, ShardMapEpoch: 1},
			Principal: testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional older-epoch base: %v", err)
		}
		if posA.ShardMapEpoch != 2 || posA.LSN != 6 {
			t.Fatalf("W_reg = %+v, want LSN=6 ShardMapEpoch=2", posA)
		}
		hA.Close()

		// (b) Idle shard returns W_reg.ShardMapEpoch == nodeEpoch after OnShardMapEpoch(7).
		r.OnShardMapEpoch(7)
		hIdle, posIdle, err := r.RegisterProvisional(t.Context(), Spec{
			ID:        testWatchID(61),
			ShardID:   "shard_2",
			BasePos:   Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 2},
			Principal: testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional idle shard: %v", err)
		}
		if posIdle.ShardMapEpoch != 7 {
			t.Fatalf("idle shard W_reg.ShardMapEpoch = %d, want 7", posIdle.ShardMapEpoch)
		}
		hIdle.Close()

		// (c) Future-epoch base waits until OnShardMapEpoch advances and wakes waiter.
		waiterReady := make(chan struct{}, 1)
		r.SetWaiterRegisteredHook(func(ids.ShardID, Pos) {
			select {
			case waiterReady <- struct{}{}:
			default:
			}
		})
		done := make(chan Pos, 1)
		w := testworkers.Start(1, func(int) error {
			h, p, err := r.RegisterProvisional(t.Context(), Spec{
				ID:        testWatchID(62),
				ShardID:   "shard_2",
				BasePos:   Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 9},
				Principal: testPrincipal(t),
			})
			if err != nil {
				return err
			}
			h.Close()
			done <- p
			return nil
		})
		<-waiterReady
		r.OnShardMapEpoch(8)
		synctest.Wait()
		select {
		case p := <-done:
			t.Fatalf("RegisterProvisional returned at epoch 8, want wait for epoch 9: %+v", p)
		default:
		}
		r.OnShardMapEpoch(9)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if got := <-done; got.ShardMapEpoch != 9 {
			t.Fatalf("W_reg.ShardMapEpoch = %d, want 9", got.ShardMapEpoch)
		}
	})
}

func TestSharedReadsWithoutReadsSharedFlagSetsRefLSN(t *testing.T) {
	r := newTestReg()
	h, wReg, err := r.RegisterProvisional(t.Context(), Spec{
		ID:          testWatchID(65),
		ShardID:     "shard_1",
		BasePos:     Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		ReadsShared: false,
		SharedReads: []commitrequest.Range{commitrequest.Point([]byte("shared/k"))},
		Principal:   testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if got := wReg.RefLSN; got != opt.Some(logentry.LSN(10)) {
		t.Fatalf("W_reg.RefLSN = %+v, want Some(10)", got)
	}
	r.OnRefApplied(11, 2, []commitrequest.Range{commitrequest.Point([]byte("shared/k"))})
	select {
	case ev := <-h.Wake():
		if _, ok := ev.Outcome.(OutcomeChanged); !ok || ev.Pos.RefLSN != opt.Some(logentry.LSN(11)) {
			t.Fatalf("WakeEvent = %+v, want OutcomeChanged at RefLSN=11", ev)
		}
	default:
		t.Fatal("watch with SharedReads and ReadsShared=false did not wake on OnRefApplied")
	}
}

func TestFenceTransitionsEvictAfterUnlock(t *testing.T) {
	r := New(Config{
		Shards: []ShardInit{
			{ID: "shard_1", Pos: ShardPos{LSN: 5, CatalogVersion: 2}},
		},
		ShardMapEpoch: 1,
	})
	tokA := testFenceToken(t, 1)
	tokB := testFenceToken(t, 2)
	fenceA := FenceState{FenceID: fencetoken.NewFenceID([16]byte{15: 0x0a}), TokenDigest: tokA.Sum()}
	fenceB := FenceState{FenceID: fencetoken.NewFenceID([16]byte{15: 0x0b}), TokenDigest: tokB.Sum()}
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

	// 1. FENCE with tokA evicts tokenless watch (with tenantType, tenant, fenceId) and keeps tokA watch.
	r.OnFenceApplied("shard_1", kt, opt.Some(fenceA))
	if err := evicted[hNone.ID()]; err == nil {
		t.Fatal("tokenless watch was not evicted by FENCE")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("evict error = %v, want TENANT_FENCED", err)
	} else if tt, ok := de.Value(reasons.MetadataTenantType); !ok || tt != "public" {
		t.Fatalf("tenantType metadata = (%q, %t), want public", tt, ok)
	} else if tn, ok := de.Value(reasons.MetadataTenant); !ok || tn != "tenant-a" {
		t.Fatalf("tenant metadata = (%q, %t), want tenant-a", tn, ok)
	} else if fid, ok := de.Value(reasons.MetadataFenceId); !ok || fid != fenceA.FenceID.IdentName() {
		t.Fatalf("fenceId metadata = (%q, %t), want %s", fid, ok, fenceA.FenceID.IdentName())
	} else if strings.Contains(de.Error(), "which it cannot carry") || !strings.Contains(de.Error(), "fence_token") {
		t.Fatalf("unexpected Watch fence message: %q", de.Error())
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

	// 3. UNFENCE evicts tokB watch (with tenantType, tenant, without fenceId) and keeps tokenless watch.
	hNone2 := register(43, fencetoken.Digest{})
	r.OnFenceApplied("shard_1", kt, opt.None[FenceState]())
	if err := evicted[hTokB.ID()]; err == nil {
		t.Fatal("tokenized watch was not evicted by UNFENCE")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("UNFENCE evict error = %v, want TENANT_FENCED", err)
	} else if tt, ok := de.Value(reasons.MetadataTenantType); !ok || tt != "public" {
		t.Fatalf("UNFENCE tenantType metadata = (%q, %t), want public", tt, ok)
	} else if _, hasFID := de.Value(reasons.MetadataFenceId); hasFID {
		t.Fatal("UNFENCE evict error unexpectedly included fenceId")
	} else if !strings.Contains(de.Error(), "fence_token") {
		t.Fatalf("unexpected Watch unfence message: %q", de.Error())
	}
	if _, gone := evicted[hNone2.ID()]; gone {
		t.Fatal("tokenless watch was evicted by UNFENCE")
	}

	// 4. OnShardFencesReplaced evicts tokenless watch when replacement map fences its tenant.
	r.OnShardFencesReplaced("shard_1", map[keyspace.Tenant]FenceState{kt: fenceA})
	if _, ok := evicted[hNone2.ID()]; !ok {
		t.Fatal("OnShardFencesReplaced did not evict watch")
	}
}

func TestKillGuardsProvisionalAndEvictsAfterUnlock(t *testing.T) {
	r := newTestReg()
	wid := testWatchID(70)
	var evictErr error
	var evictSawUnlocked bool
	h, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:        wid,
		ShardID:   "shard_1",
		BasePos:   Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		Principal: testPrincipal(t),
		Evict: func(e error) {
			// Re-entering Snapshot proves Registry.mu is released before Evict runs.
			_ = r.Snapshot("n1")
			evictSawUnlocked = true
			evictErr = e
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	// Provisional watch must not be killed.
	if r.Kill(wid) {
		t.Fatal("Kill returned true on provisional watch, want false")
	}
	if evictErr != nil {
		t.Fatalf("Kill invoked Evict on provisional watch: %v", evictErr)
	}
	select {
	case ev := <-h.Wake():
		t.Fatalf("Kill woke provisional watch: %+v", ev)
	default:
	}

	// Promoting succeeds, proving provisional watch was undisturbed; Kill now evicts and wakes.
	if !h.Promote() {
		t.Fatal("Promote failed after rejected Kill on provisional watch")
	}
	if !r.Kill(wid) {
		t.Fatal("Kill returned false on promoted watch, want true")
	}
	if !evictSawUnlocked {
		t.Fatal("Kill did not invoke Evict outside Registry.mu")
	}
	if de, ok := errors.AsType[*dberr.Error](evictErr); !ok || de.Reason() != reasons.QueryKilled {
		t.Fatalf("Kill Evict err = %v, want QUERY_KILLED", evictErr)
	}
	select {
	case ev := <-h.Wake():
		if _, ok := ev.Outcome.(OutcomeKilled); !ok {
			t.Fatalf("Kill wake outcome = %T, want OutcomeKilled", ev.Outcome)
		}
	default:
		t.Fatal("Kill did not deliver OutcomeKilled on Wake channel")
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
					r.OnShardApplied("shard_1", ShardPos{LSN: curLSN, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(key)})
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

func TestTenThousandWatchesReverseBitmapSubLinear(t *testing.T) {
	r := newTestReg()
	prefix, err := tablekey.BitmapReversePrefix(7, 2, keyspace.ForTenant(1, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	handles := make([]*Handle, MaxWatches)
	for i := range MaxWatches {
		bm := bitmap.NewRoaring()
		// Distinct 65,536-row container for each watch, with row offset 1.
		bm.Add(uint64(i)<<16 | 1)
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(uint64(10000 + i + 1)),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, bm)},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional(%d): %v", i, err)
		}
		h.Promote()
		handles[i] = h
	}
	// 1,000 non-hitting writes: half to unoccupied containers, half to occupied containers with different low16.
	lsn := logentry.LSN(5)
	for i := range 1000 {
		var row uint64
		if i%2 == 0 {
			row = uint64(MaxWatches+i)<<16 | 1
		} else {
			row = uint64(i)<<16 | 2
		}
		span := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(row), ids.RowID(row))
		lsn++
		r.OnShardApplied("shard_1", ShardPos{LSN: lsn, CatalogVersion: 2}, []commitrequest.Range{{Lower: span.Start, Upper: span.End}})
		if visits := r.LastMatchVisits(); visits > 2 {
			t.Fatalf("write %d (row=%d) visited %d nodes/refs, want <= 2", i, row, visits)
		}
	}
	// Single hitting point write wakes only watch 4242.
	hitRow := uint64(4242)<<16 | 1
	hitSpan := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(hitRow), ids.RowID(hitRow))
	lsn++
	r.OnShardApplied("shard_1", ShardPos{LSN: lsn, CatalogVersion: 2}, []commitrequest.Range{{Lower: hitSpan.Start, Upper: hitSpan.End}})
	if visits := r.LastMatchVisits(); visits > 2 {
		t.Fatalf("hitting write visited %d nodes/refs, want <= 2", visits)
	}
	select {
	case <-handles[4242].Wake():
	default:
		t.Fatal("target reverse watch 4242 did not wake")
	}
	// Wide DeleteRange wakes all remaining watches on the prefix and empties reverse index.
	wide := tablekey.BitmapReverseRowSpan(prefix, 0, ids.RowID(uint64(MaxWatches)<<16))
	lsn++
	r.OnShardApplied("shard_1", ShardPos{LSN: lsn, CatalogVersion: 2}, []commitrequest.Range{{Lower: wide.Start, Upper: wide.End}})
	for i, h := range handles {
		if i == 4242 {
			continue
		}
		select {
		case <-h.Wake():
		default:
			t.Fatalf("reverse watch %d did not wake on wide DeleteRange", i)
		}
	}
	if got := r.TreeBucketCount("shard_1"); got != 0 {
		t.Fatalf("TreeBucketCount after wide DeleteRange = %d, want 0", got)
	}
	// Multi-chunk full span watch uses fullSpans and cleans up.
	bigBM := bitmap.NewRoaring()
	bigBM.AddRange(10<<16, 100<<16)
	hBig, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:         testWatchID(99999),
		ShardID:    "shard_1",
		BasePos:    Pos{LSN: lsn, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, bigBM)},
		Principal:  testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	hBig.Promote()
	bigHit := tablekey.BitmapReverseRowSpan(prefix, 50<<16|7, 50<<16|7)
	lsn++
	r.OnShardApplied("shard_1", ShardPos{LSN: lsn, CatalogVersion: 2}, []commitrequest.Range{{Lower: bigHit.Start, Upper: bigHit.End}})
	select {
	case <-hBig.Wake():
	default:
		t.Fatal("large full-chunk span reverse watch did not wake")
	}
	hBig.Close()
	if got := r.TreeBucketCount("shard_1"); got != 0 {
		t.Fatalf("TreeBucketCount after full-chunk span cleanup = %d, want 0", got)
	}
}

func assertTreeInvariants(t *testing.T, tr *intervalTree) {
	t.Helper()
	if tr.root == nil {
		if tr.count != 0 {
			t.Fatalf("empty tree has count %d, want 0", tr.count)
		}
		return
	}
	leafDepth := -1
	total := 0
	var prev keyRange
	hasPrev := false
	var walk func(n *intervalNode, depth int) ([]byte, []byte, []byte, bool)
	walk = func(n *intervalNode, depth int) ([]byte, []byte, []byte, bool) {
		if len(n.items) == 0 || len(n.items) > treeMaxItems {
			t.Fatalf("node at depth %d has %d items, want 1..%d", depth, len(n.items), treeMaxItems)
		}
		if depth > 0 && len(n.items) < treeMinItems {
			t.Fatalf("non-root node at depth %d has %d items, want >= %d", depth, len(n.items), treeMinItems)
		}
		isLeaf := len(n.children) == 0
		if isLeaf {
			if leafDepth < 0 {
				leafDepth = depth
			} else if depth != leafDepth {
				t.Fatalf("unbalanced leaf depths: got %d, want %d", depth, leafDepth)
			}
		} else if len(n.children) != len(n.items)+1 {
			t.Fatalf("internal node at depth %d has %d children for %d items", depth, len(n.children), len(n.items))
		}
		var minL, maxL, maxE []byte
		var hasInf bool
		for i := range len(n.items) {
			if !isLeaf {
				cMin, cMax, cEnd, cInf := walk(n.children[i], depth+1)
				if i == 0 {
					minL = cMin
				}
				maxL = cMax
				if cInf {
					hasInf = true
					maxE = nil
				} else if !hasInf && (maxE == nil || bytes.Compare(cEnd, maxE) > 0) {
					maxE = cEnd
				}
			}
			it := n.items[i]
			if hasPrev && compareRange(prev, it.rng) >= 0 {
				t.Fatalf("tree order violated: [%x,%x) >= [%x,%x)", prev.Lower, prev.Upper, it.rng.Lower, it.rng.Upper)
			}
			prev = it.rng
			hasPrev = true
			total++
			if isLeaf && i == 0 {
				minL = it.rng.Lower
			}
			if isLeaf {
				maxL = it.rng.Lower
			}
			if it.rng.Upper == nil {
				hasInf = true
				maxE = nil
			} else if !hasInf && (maxE == nil || bytes.Compare(it.rng.Upper, maxE) > 0) {
				maxE = it.rng.Upper
			}
		}
		if !isLeaf {
			_, cMax, cEnd, cInf := walk(n.children[len(n.items)], depth+1)
			maxL = cMax
			if cInf {
				hasInf = true
				maxE = nil
			} else if !hasInf && (maxE == nil || bytes.Compare(cEnd, maxE) > 0) {
				maxE = cEnd
			}
		}
		if !bytes.Equal(n.minLower, minL) {
			t.Fatalf("depth %d minLower = %x, want %x", depth, n.minLower, minL)
		}
		if !bytes.Equal(n.maxLower, maxL) {
			t.Fatalf("depth %d maxLower = %x, want %x", depth, n.maxLower, maxL)
		}
		if n.hasInf != hasInf {
			t.Fatalf("depth %d hasInf = %t, want %t", depth, n.hasInf, hasInf)
		}
		if !hasInf && !bytes.Equal(n.maxEnd, maxE) {
			t.Fatalf("depth %d maxEnd = %x, want %x", depth, n.maxEnd, maxE)
		}
		return minL, maxL, maxE, hasInf
	}
	walk(tr.root, 0)
	if total != tr.count {
		t.Fatalf("tree count = %d, walked %d", tr.count, total)
	}
}

func treeDepth(tr *intervalTree) int {
	d := 0
	for n := tr.root; n != nil; {
		d++
		if len(n.children) == 0 {
			break
		}
		n = n.children[0]
	}
	return d
}

func TestIntervalTreeInvariantsAndChurn(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 342201))
	var tr intervalTree
	var ptTree intervalTree
	buckets := make([]*intervalBucket, 0, 2200)
	byKey := map[string]*intervalBucket{}
	ptBuckets := make([]*intervalBucket, 0, 2200)
	ptByKey := map[string]*intervalBucket{}
	keyStr := func(r keyRange) string {
		if r.Upper == nil {
			return fmt.Sprintf("%x|inf", r.Lower)
		}
		return fmt.Sprintf("%x|%x", r.Lower, r.Upper)
	}
	randKey := func() []byte {
		return fmt.Appendf(nil, "k%04d", rng.IntN(4000))
	}
	randSpan := func() keyRange {
		a := randKey()
		if rng.IntN(12) == 0 {
			return keyRange{Lower: a, Upper: nil}
		}
		b := randKey()
		if c := bytes.Compare(a, b); c > 0 {
			a, b = b, a
		} else if c == 0 {
			b = append(bytes.Clone(a), 0)
		}
		return keyRange{Lower: a, Upper: b}
	}
	maxDepth := 0
	for step := range 4500 {
		// Bias toward growing past 1,500 buckets so depth reaches >= 3 before heavy churn.
		insertBias := len(buckets) < 1600 || rng.IntN(10) < 6
		if insertBias {
			r := randSpan()
			ks := keyStr(r)
			if _, exists := byKey[ks]; !exists {
				b := tr.upsertBucket(r)
				byKey[ks] = b
				buckets = append(buckets, b)
			}
			pk := randKey()
			pr := keyRange{Lower: pk, Upper: append(bytes.Clone(pk), 0)}
			pks := keyStr(pr)
			if _, exists := ptByKey[pks]; !exists {
				pb := ptTree.upsertBucket(pr)
				ptByKey[pks] = pb
				ptBuckets = append(ptBuckets, pb)
			}
		} else if len(buckets) > 0 {
			// Delete from varied positions to exercise internal deletes, left/right borrows, and merges.
			idx := rng.IntN(len(buckets))
			b := buckets[idx]
			if !tr.deleteBucket(b) {
				t.Fatalf("step %d: deleteBucket failed", step)
			}
			delete(byKey, keyStr(b.rng))
			last := len(buckets) - 1
			buckets[idx] = buckets[last]
			buckets[last] = nil
			buckets = buckets[:last]
			if len(ptBuckets) > 0 {
				pidx := rng.IntN(len(ptBuckets))
				pb := ptBuckets[pidx]
				if !ptTree.deleteBucket(pb) {
					t.Fatalf("step %d: pt deleteBucket failed", step)
				}
				delete(ptByKey, keyStr(pb.rng))
				plast := len(ptBuckets) - 1
				ptBuckets[pidx] = ptBuckets[plast]
				ptBuckets[plast] = nil
				ptBuckets = ptBuckets[:plast]
			}
		}
		if d := treeDepth(&tr); d > maxDepth {
			maxDepth = d
		}
		if step%250 == 0 || step == 4499 {
			assertTreeInvariants(t, &tr)
			assertTreeInvariants(t, &ptTree)
			// Brute-force query equivalence for spans and points.
			for range 10 {
				q := randSpan()
				got := map[*intervalBucket]bool{}
				tr.collectOverlapping(q, nil, func(b *intervalBucket) { got[b] = true })
				for _, b := range buckets {
					overlaps := (b.rng.Upper == nil || bytes.Compare(b.rng.Upper, q.Lower) > 0) &&
						(q.Upper == nil || bytes.Compare(b.rng.Lower, q.Upper) < 0)
					if got[b] != overlaps {
						t.Fatalf("step %d span query [%x,%x) vs [%x,%x): got=%t want=%t", step, q.Lower, q.Upper, b.rng.Lower, b.rng.Upper, got[b], overlaps)
					}
				}
				gotPt := map[*intervalBucket]bool{}
				ptTree.collectPointsInRange(q, nil, func(b *intervalBucket) { gotPt[b] = true })
				for _, b := range ptBuckets {
					in := bytes.Compare(b.rng.Lower, q.Lower) >= 0 && (q.Upper == nil || bytes.Compare(b.rng.Lower, q.Upper) < 0)
					if gotPt[b] != in {
						t.Fatalf("step %d point query [%x,%x) vs %x: got=%t want=%t", step, q.Lower, q.Upper, b.rng.Lower, gotPt[b], in)
					}
				}
			}
		}
	}
	if maxDepth < 3 {
		t.Fatalf("max tree depth = %d, want >= 3", maxDepth)
	}
	// Deterministically trigger left borrow and verify ancestor maxEnd/minLower/maxLower invariants after every delete.
	var lbTree intervalTree
	lbBuckets := make([]*intervalBucket, 0, 64)
	for i := range 64 {
		lo := fmt.Appendf(nil, "a%03d", i)
		hi := fmt.Appendf(nil, "z%03d", 100-i)
		lbBuckets = append(lbBuckets, lbTree.upsertBucket(keyRange{Lower: lo, Upper: hi}))
	}
	assertTreeInvariants(t, &lbTree)
	// Delete from right child to force left borrow from left sibling whose rightmost item has a larger maxEnd.
	for i := 63; i >= 32; i-- {
		if !lbTree.deleteBucket(lbBuckets[i]) {
			t.Fatalf("left-borrow delete %d failed", i)
		}
		assertTreeInvariants(t, &lbTree)
	}
}

func TestCloseUnblocksWaitersAndConcurrentLocalRefRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newTestReg()
		waiterReady := make(chan struct{}, 1)
		r.SetWaiterRegisteredHook(func(ids.ShardID, Pos) {
			select {
			case waiterReady <- struct{}{}:
			default:
			}
		})
		errCh := make(chan error, 1)
		w := testworkers.Start(1, func(int) error {
			_, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:        testWatchID(80),
				ShardID:   "shard_1",
				BasePos:   Pos{LSN: 999, CatalogVersion: 2, ShardMapEpoch: 1},
				Principal: testPrincipal(t),
			})
			errCh <- err
			return nil
		})
		<-waiterReady
		r.Close()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if err := <-errCh; err == nil {
			t.Fatal("RegisterProvisional returned nil after Close, want LEADER_UNAVAILABLE")
		} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.LeaderUnavailable {
			t.Fatalf("RegisterProvisional after Close = %v, want LEADER_UNAVAILABLE", err)
		}

		// Concurrent OnShardApplied + OnRefApplied on dual local+shared watch:
		// single wake and zero leftover entries in both trees.
		r2 := newTestReg()
		localKey := []byte("local/k")
		sharedKey := []byte("shared/k")
		lsn := logentry.LSN(5)
		refLSN := logentry.LSN(10)
		for i := range 32 {
			lsn++
			refLSN++
			curLSN, curRef := lsn, refLSN
			h, _, err := r2.RegisterProvisional(t.Context(), Spec{
				ID:          testWatchID(uint64(800 + i)),
				ShardID:     "shard_1",
				BasePos:     Pos{LSN: curLSN - 1, RefLSN: opt.Some(curRef - 1), CatalogVersion: 2, ShardMapEpoch: 1},
				ReadsShared: true,
				LocalReads:  []commitrequest.Range{commitrequest.Point(localKey)},
				SharedReads: []commitrequest.Range{commitrequest.Point(sharedKey)},
				Principal:   testPrincipal(t),
			})
			if err != nil {
				t.Fatal(err)
			}
			h.Promote()
			gate := make(chan struct{})
			race := testworkers.Start(2, func(idx int) error {
				<-gate
				if idx == 0 {
					r2.OnShardApplied("shard_1", ShardPos{LSN: curLSN, CatalogVersion: 2}, []commitrequest.Range{commitrequest.Point(localKey)})
				} else {
					r2.OnRefApplied(curRef, 2, []commitrequest.Range{commitrequest.Point(sharedKey)})
				}
				return nil
			})
			close(gate)
			if err := race.Wait(); err != nil {
				t.Fatal(err)
			}
			ev := <-h.Wake()
			if _, ok := ev.Outcome.(OutcomeChanged); !ok {
				t.Fatalf("iter %d: outcome = %T, want OutcomeChanged", i, ev.Outcome)
			}
			select {
			case extra := <-h.Wake():
				t.Fatalf("iter %d: received duplicate wake: %+v", i, extra)
			default:
			}
			if got := r2.TreeBucketCount("shard_1"); got != 0 {
				t.Fatalf("iter %d: local TreeBucketCount = %d, want 0", i, got)
			}
			if got := r2.RefTreeBucketCount(); got != 0 {
				t.Fatalf("iter %d: RefTreeBucketCount = %d, want 0", i, got)
			}
			h.Close()
		}
	})
}

func TestReverseBitmapSpanIndexBounded(t *testing.T) {
	r := newTestReg()
	prefix, err := tablekey.BitmapReversePrefix(7, 2, keyspace.ForTenant(1, "acme"))
	if err != nil {
		t.Fatal(err)
	}

	makeSpanBM := func(watchIdx int) *bitmap.RoaringBitmap {
		bm := bitmap.NewRoaring()
		for s := range 24 {
			startHigh := uint64(watchIdx*24+s) * 66
			bm.AddRange(startHigh<<16, (startHigh+64)<<16)
		}
		return bm
	}

	// Single watch with 24 spans x 64 chunks (~100M rows) inserts 0 byContainer
	// entries and exactly 24 fullSpans entries rather than expanding to 1,536.
	firstBM := makeSpanBM(0)
	if encLen := len(firstBM.Encode()); encLen > 128 {
		t.Fatalf("encoded 24-span bitmap = %d bytes, want <= 128", encLen)
	}
	h0, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:         testWatchID(200001),
		ShardID:    "shard_1",
		BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, firstBM)},
		Principal:  testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	wantOne := ReverseIndexStats{Prefixes: 1, AllRefs: 1, ByContainer: 0, FullSpans: 24, SpanRefs: 24}
	if got := r.ReverseStats("shard_1"); got != wantOne {
		t.Fatalf("single 24-span watch ReverseStats = %+v, want %+v", got, wantOne)
	}
	h0.Close()
	if got := r.ReverseStats("shard_1"); got != (ReverseIndexStats{}) {
		t.Fatalf("after closing single 24-span watch ReverseStats = %+v, want zero", got)
	}

	// 1,000 watches each carrying 24 x 64-chunk spans keep byContainer empty
	// and match a single row via fullSpans in O(log spans).
	const watchCount = 1000
	handles := make([]*Handle, watchCount)
	for i := range watchCount {
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(uint64(210000 + i)),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, makeSpanBM(i))},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("RegisterProvisional(%d): %v", i, err)
		}
		h.Promote()
		handles[i] = h
	}
	wantMany := ReverseIndexStats{
		Prefixes:    1,
		AllRefs:     watchCount,
		ByContainer: 0,
		FullSpans:   watchCount * 24,
		SpanRefs:    watchCount * 24,
	}
	if got := r.ReverseStats("shard_1"); got != wantMany {
		t.Fatalf("1,000-watch ReverseStats = %+v, want %+v", got, wantMany)
	}

	targetRow := ids.RowID((uint64(500*24+12)*66 + 17) << 16)
	hit := tablekey.BitmapReverseRowSpan(prefix, targetRow, targetRow)
	r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 2}, []commitrequest.Range{{Lower: hit.Start, Upper: hit.End}})
	if visits := r.LastMatchVisits(); visits > 64 {
		t.Fatalf("1,000-watch point match visited %d nodes/refs, want <= 64", visits)
	}
	for i, h := range handles {
		if i == 500 {
			select {
			case ev := <-h.Wake():
				if _, ok := ev.Outcome.(OutcomeChanged); !ok {
					t.Fatalf("target watch 500 outcome = %T, want OutcomeChanged", ev.Outcome)
				}
			default:
				t.Fatal("target watch 500 did not wake")
			}
			continue
		}
		select {
		case ev := <-h.Wake():
			t.Fatalf("non-target watch %d woke: %+v", i, ev)
		default:
		}
		h.Close()
	}
	if got := r.ReverseStats("shard_1"); got != (ReverseIndexStats{}) {
		t.Fatalf("after cleanup ReverseStats = %+v, want zero", got)
	}
}

func TestReverseBitmapBoundariesAndInnerPrefixCleanup(t *testing.T) {
	prefix, err := tablekey.BitmapReversePrefix(7, 2, keyspace.ForTenant(1, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	ptWrite := func(row uint64) commitrequest.Range {
		sp := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(row), ids.RowID(row))
		return commitrequest.Range{Lower: sp.Start, Upper: sp.End}
	}
	rngWrite := func(lo, hi uint64) commitrequest.Range {
		sp := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(lo), ids.RowID(hi))
		return commitrequest.Range{Lower: sp.Start, Upper: sp.End}
	}

	// 1. Inner-prefix cleanup: closing one of two watches sharing a prefix must
	// delete its empty byContainer, spanRefs, and fullSpans entries immediately.
	t.Run("inner_prefix_cleanup", func(t *testing.T) {
		r := newTestReg()
		bmA := bitmap.NewRoaring()
		bmA.Add(1<<16 | 7)
		bmA.AddRange(10<<16, 14<<16)
		bmB := bitmap.NewRoaring()
		bmB.Add(5<<16 | 9)
		bmB.AddRange(20<<16, 25<<16)

		hA, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(300001),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, bmA)},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatal(err)
		}
		hB, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         testWatchID(300002),
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, bmB)},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := r.ReverseStats("shard_1"), (ReverseIndexStats{Prefixes: 1, AllRefs: 2, ByContainer: 2, FullSpans: 2, SpanRefs: 2}); got != want {
			t.Fatalf("both open ReverseStats = %+v, want %+v", got, want)
		}
		hA.Close()
		if got, want := r.ReverseStats("shard_1"), (ReverseIndexStats{Prefixes: 1, AllRefs: 1, ByContainer: 1, FullSpans: 1, SpanRefs: 1}); got != want {
			t.Fatalf("after closing A (B still open) ReverseStats = %+v, want %+v", got, want)
		}
		hB.Close()
		if got := r.ReverseStats("shard_1"); got != (ReverseIndexStats{}) {
			t.Fatalf("after closing B ReverseStats = %+v, want zero", got)
		}
	})

	// 2. Shared 1-chunk bucket and shared multi-chunk span stay alive until both close.
	t.Run("shared_bucket_and_span_retention", func(t *testing.T) {
		r := newTestReg()
		bm := bitmap.NewRoaring()
		bm.Add(3<<16 | 1)
		bm.AddRange(30<<16, 34<<16)
		reg := func(id uint64) *Handle {
			h, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:         testWatchID(id),
				ShardID:    "shard_1",
				BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
				LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, bm)},
				Principal:  testPrincipal(t),
			})
			if err != nil {
				t.Fatal(err)
			}
			return h
		}
		hC := reg(300011)
		hD := reg(300012)
		if got, want := r.ReverseStats("shard_1"), (ReverseIndexStats{Prefixes: 1, AllRefs: 2, ByContainer: 1, FullSpans: 1, SpanRefs: 1}); got != want {
			t.Fatalf("both shared open ReverseStats = %+v, want %+v", got, want)
		}
		hC.Close()
		if got, want := r.ReverseStats("shard_1"), (ReverseIndexStats{Prefixes: 1, AllRefs: 1, ByContainer: 1, FullSpans: 1, SpanRefs: 1}); got != want {
			t.Fatalf("one shared open ReverseStats = %+v, want %+v", got, want)
		}
		hD.Close()
		if got := r.ReverseStats("shard_1"); got != (ReverseIndexStats{}) {
			t.Fatalf("none shared open ReverseStats = %+v, want zero", got)
		}
	})

	// 3. Explicit chunk-boundary cases for point and range writes (0xFFFF, 0x10000,
	// fullSpans range overlap, exact hiChunk edge, 64/65/66-chunk spans, math.MaxUint64).
	const maxChunk = math.MaxUint64 >> 16
	cases := []struct {
		name  string
		build func() *bitmap.RoaringBitmap
		write commitrequest.Range
		hit   bool
	}{
		{
			name:  "point_0xffff_hit",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(0xFFFF); return b },
			write: ptWrite(0xFFFF),
			hit:   true,
		},
		{
			name:  "point_0xffff_miss_0x10000",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(0xFFFF); return b },
			write: ptWrite(0x10000),
			hit:   false,
		},
		{
			name:  "point_0x10000_miss_0xffff",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(0x10000); return b },
			write: ptWrite(0xFFFF),
			hit:   false,
		},
		{
			name:  "point_0x10000_hit",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(0x10000); return b },
			write: ptWrite(0x10000),
			hit:   true,
		},
		{
			name:  "narrow_range_hits_fullSpans_middle",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.AddRange(10<<16, 14<<16); return b },
			write: rngWrite(11<<16, 12<<16|5),
			hit:   true,
		},
		{
			name:  "narrow_range_hits_fullSpans_at_exact_hiChunk",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.AddRange(10<<16, 14<<16); return b },
			write: rngWrite(8<<16, 10<<16),
			hit:   true,
		},
		{
			name:  "narrow_range_hits_byContainer_at_exact_hiChunk",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(10<<16 | 3); return b },
			write: rngWrite(8<<16, 10<<16|3),
			hit:   true,
		},
		{
			name:  "range_65_chunks_hits_exact_last_chunk",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(64<<16 | 1); return b },
			write: rngWrite(0, 64<<16|1),
			hit:   true,
		},
		{
			name:  "range_66_chunks_falls_back_to_allRefs",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(65<<16 | 1); return b },
			write: rngWrite(0, 65<<16|1),
			hit:   true,
		},
		{
			name:  "range_66_chunks_misses_chunk_66",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(66<<16 | 1); return b },
			write: rngWrite(0, 65<<16|0xFFFF),
			hit:   false,
		},
		{
			name:  "point_maxuint64_hit",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(math.MaxUint64); return b },
			write: ptWrite(math.MaxUint64),
			hit:   true,
		},
		{
			name:  "point_maxuint64_miss_prev",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(math.MaxUint64); return b },
			write: ptWrite(math.MaxUint64 - 1),
			hit:   false,
		},
		{
			name:  "range_ending_at_maxuint64_hit",
			build: func() *bitmap.RoaringBitmap { b := bitmap.NewRoaring(); b.Add(math.MaxUint64); return b },
			write: rngWrite(math.MaxUint64-2, math.MaxUint64),
			hit:   true,
		},
		{
			name: "top_fullSpans_narrow_range_hit",
			build: func() *bitmap.RoaringBitmap {
				b := bitmap.NewRoaring()
				b.AddRange((maxChunk-2)<<16, math.MaxUint64)
				b.Add(math.MaxUint64)
				return b
			},
			write: rngWrite((maxChunk-1)<<16, math.MaxUint64),
			hit:   true,
		},
		{
			name: "top_fullSpans_point_before_miss",
			build: func() *bitmap.RoaringBitmap {
				b := bitmap.NewRoaring()
				b.AddRange((maxChunk-2)<<16, math.MaxUint64)
				b.Add(math.MaxUint64)
				return b
			},
			write: ptWrite(((maxChunk - 3) << 16) | 0xFFFF),
			hit:   false,
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestReg()
			h, _, err := r.RegisterProvisional(t.Context(), Spec{
				ID:         testWatchID(uint64(310000 + i)),
				ShardID:    "shard_1",
				BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
				LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, tc.build())},
				Principal:  testPrincipal(t),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 2}, []commitrequest.Range{tc.write})
			select {
			case <-h.Wake():
				if !tc.hit {
					t.Fatalf("%s woke falsely", tc.name)
				}
			default:
				if tc.hit {
					t.Fatalf("%s missed matching write", tc.name)
				}
			}
		})
	}
}

func TestReverseBitmapMatchesModelAcrossChunks(t *testing.T) {
	rng := rand.New(rand.NewPCG(3402, 2201))
	r := newTestReg()
	prefix, err := tablekey.BitmapReversePrefix(7, 2, keyspace.ForTenant(1, "acme"))
	if err != nil {
		t.Fatal(err)
	}
	const maxChunk = math.MaxUint64 >> 16
	chunks := []uint64{0, 1, 2, 10, 11, 14, 63, 64, 65, 66, maxChunk - 2, maxChunk - 1}
	lows := []uint64{0, 1, 7, 0xFFFE, 0xFFFF}
	randRow := func() uint64 {
		return chunks[rng.IntN(len(chunks))]<<16 | lows[rng.IntN(len(lows))]
	}
	randBM := func() *bitmap.RoaringBitmap {
		bm := bitmap.NewRoaring()
		switch rng.IntN(4) {
		case 0:
			for range 1 + rng.IntN(3) {
				bm.Add(randRow())
			}
		case 1:
			c := chunks[rng.IntN(len(chunks)-1)]
			bm.AddRange(c<<16, (c+1)<<16)
		case 2:
			c := chunks[rng.IntN(len(chunks)-2)]
			span := uint64(2 + rng.IntN(3))
			if c+span >= maxChunk {
				bm.AddRange((maxChunk-2)<<16, math.MaxUint64)
				bm.Add(math.MaxUint64)
			} else {
				bm.AddRange(c<<16, (c+span)<<16)
			}
		default:
			bm.Add(randRow())
			c := chunks[rng.IntN(len(chunks)-2)]
			if c+2 < maxChunk {
				bm.AddRange(c<<16, (c+2)<<16)
			}
		}
		return bm
	}
	type modelEntry struct {
		h  *Handle
		bm *bitmap.RoaringBitmap
	}
	model := map[ids.WatchID]modelEntry{}
	var nextID uint64 = 400000
	lsn := logentry.LSN(5)
	for step := range 150 {
		nextID++
		id := testWatchID(nextID)
		bm := randBM()
		h, _, err := r.RegisterProvisional(t.Context(), Spec{
			ID:         id,
			ShardID:    "shard_1",
			BasePos:    Pos{LSN: lsn, CatalogVersion: 2, ShardMapEpoch: 1},
			LocalReads: []commitrequest.Range{commitrequest.ReverseRead(prefix, bm)},
			Principal:  testPrincipal(t),
		})
		if err != nil {
			t.Fatalf("step %d RegisterProvisional: %v", step, err)
		}
		model[id] = modelEntry{h: h, bm: bm}
		if len(model) > 6 && rng.IntN(2) == 0 {
			for k, m := range model {
				m.h.Close()
				delete(model, k)
				break
			}
		}
		lo, hi := randRow(), randRow()
		if lo > hi {
			lo, hi = hi, lo
		}
		isPt := rng.IntN(2) == 0
		if isPt {
			hi = lo
		}
		sp := tablekey.BitmapReverseRowSpan(prefix, ids.RowID(lo), ids.RowID(hi))
		lsn++
		r.OnShardApplied("shard_1", ShardPos{LSN: lsn, CatalogVersion: 2}, []commitrequest.Range{{Lower: sp.Start, Upper: sp.End}})
		for id, m := range model {
			var want bool
			if isPt {
				want = m.bm.Contains(lo)
			} else {
				want = m.bm.HasAnyInRange(lo, hi)
			}
			select {
			case <-m.h.Wake():
				if !want {
					t.Fatalf("step %d watch %s fired falsely for [%d, %d] (pt=%t)", step, id, lo, hi, isPt)
				}
				delete(model, id)
			default:
				if want {
					t.Fatalf("step %d watch %s missed [%d, %d] (pt=%t)", step, id, lo, hi, isPt)
				}
			}
		}
	}
	for _, m := range model {
		m.h.Close()
	}
	if got := r.ReverseStats("shard_1"); got != (ReverseIndexStats{}) {
		t.Fatalf("after closing all model watches ReverseStats = %+v, want zero", got)
	}
}

func TestNameKeyOnlyWriteInvalidatesAsCatalogChanged(t *testing.T) {
	r := newTestReg()
	nameKey := append(bytes.Clone(keys.Name.Tag()), []byte("public\x00items")...)
	h, _, err := r.RegisterProvisional(t.Context(), Spec{
		ID:         testWatchID(91),
		ShardID:    "shard_1",
		BasePos:    Pos{LSN: 5, CatalogVersion: 2, ShardMapEpoch: 1},
		LocalReads: []commitrequest.Range{commitrequest.Point(nameKey)},
		Principal:  testPrincipal(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if !h.Promote() {
		t.Fatal("Promote failed")
	}
	r.OnShardApplied("shard_1", ShardPos{LSN: 6, CatalogVersion: 3}, []commitrequest.Range{commitrequest.Point(nameKey)})
	select {
	case ev := <-h.Wake():
		if _, ok := ev.Outcome.(OutcomeCatalogChanged); !ok {
			t.Fatalf("outcome = %T, want OutcomeCatalogChanged", ev.Outcome)
		}
		if ev.Pos.LSN != 6 || ev.Pos.CatalogVersion != 3 {
			t.Fatalf("pos = %+v, want LSN=6 CatalogVersion=3", ev.Pos)
		}
	default:
		t.Fatal("expected wake on 0x09 NameKey-only write")
	}
}
