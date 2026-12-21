package txn

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// TestBitmapOverlayReadYourOwnWritesModel drives random sequences of Put,
// Delete, DeleteRange, SetBitmapBit, ClearBitmapBit, Get, Scan, and ScanReverse
// against an exact reference model of snapshot + uncommitted edits, verifying
// canonical 4,096-bit chunk encoding, empty-chunk elision, sorted BitmapEdits
// emission on Request(), and exact Recount() after every mutation.
func TestBitmapOverlayReadYourOwnWritesModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 781))

	const numChunks = 24
	const numPlain = 12
	chunkKey := func(i int) []byte {
		k, err := tablekey.BitmapForwardKey(7, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(int64(i/3))), ids.ChunkID(uint64(i%3)))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	plainKey := func(i int) []byte {
		return fmt.Appendf(nil, "p%03d", i)
	}

	s := newSnapshot(1)
	// Reference model: chunkBits maps chunk key -> set of bit offsets, plain maps plain key -> value.
	chunkBits := map[string]map[uint16]bool{}
	plainModel := map[string][]byte{}

	// Seed snapshot with initial bitmap chunks and plain keys.
	for i := range numChunks {
		if i%2 == 0 {
			var ch bitmap.Chunk
			bits := map[uint16]bool{}
			for range 5 {
				off := uint16(rng.IntN(bitmap.ChunkBits))
				ch.Set(off)
				bits[off] = true
			}
			k := string(chunkKey(i))
			s.values[k] = ch.Encode()
			chunkBits[k] = bits
		}
	}
	for i := range numPlain {
		if i%2 == 0 {
			k := string(plainKey(i))
			v := fmt.Appendf(nil, "snap-%d", i)
			s.values[k] = v
			plainModel[k] = v
		}
	}

	tx := New(s, &counter{}, request(t))

	expectedState := func() map[string][]byte {
		out := map[string][]byte{}
		for k, v := range plainModel {
			out[k] = v
		}
		for k, bits := range chunkBits {
			if len(bits) == 0 {
				continue
			}
			var ch bitmap.Chunk
			for off := range bits {
				ch.Set(off)
			}
			if enc := ch.Encode(); len(enc) > 0 {
				out[k] = enc
			}
		}
		return out
	}

	for step := range 800 {
		switch op := rng.IntN(10); {
		case op < 3: // SetBitmapBit
			k := chunkKey(rng.IntN(numChunks))
			off := uint16(rng.IntN(64))
			if err := tx.SetBitmapBit(k, off); err != nil {
				t.Fatalf("step %d SetBitmapBit: %v", step, err)
			}
			if chunkBits[string(k)] == nil {
				chunkBits[string(k)] = map[uint16]bool{}
			}
			chunkBits[string(k)][off] = true
		case op < 6: // ClearBitmapBit
			k := chunkKey(rng.IntN(numChunks))
			off := uint16(rng.IntN(64))
			if err := tx.ClearBitmapBit(k, off); err != nil {
				t.Fatalf("step %d ClearBitmapBit: %v", step, err)
			}
			delete(chunkBits[string(k)], off)
		case op == 6: // DeleteRange covering a subset of bitmap chunks
			lo := rng.IntN(numChunks)
			hi := lo + 1 + rng.IntN(numChunks-lo)
			lower := chunkKey(lo)
			var upper []byte
			if hi < numChunks {
				upper = chunkKey(hi)
			} else {
				sp, err := tablekey.BitmapForwardSpan(7, 1, keyspace.NoTenant())
				if err != nil {
					t.Fatal(err)
				}
				upper = sp.End
			}
			deleteRange(t, tx, lower, upper)
			for k := range chunkBits {
				if k >= string(lower) && k < string(upper) {
					delete(chunkBits, k)
				}
			}
		case op == 7: // Put or Delete plain key
			k := plainKey(rng.IntN(numPlain))
			if rng.IntN(2) == 0 {
				v := fmt.Appendf(nil, "v-%d", step)
				if err := tx.Put(k, v); err != nil {
					t.Fatal(err)
				}
				plainModel[string(k)] = v
			} else {
				if err := tx.Delete(k); err != nil {
					t.Fatal(err)
				}
				delete(plainModel, string(k))
			}
		case op == 8: // Get check on a chunk key
			k := chunkKey(rng.IntN(numChunks))
			got, found, err := tx.Lookup(k)
			if err != nil {
				t.Fatalf("step %d Lookup: %v", step, err)
			}
			want, wantFound := expectedState()[string(k)]
			if found != wantFound || !bytes.Equal(got, want) {
				t.Fatalf("step %d Lookup(%x) = (%x, %v), want (%x, %v)", step, k, got, found, want, wantFound)
			}
		default: // Forward and reverse Scan check across full bitmap span
			sp, err := tablekey.BitmapForwardSpan(7, 1, keyspace.NoTenant())
			if err != nil {
				t.Fatal(err)
			}
			model := expectedState()
			var wantKeys []string
			for _, k := range slices.Sorted(maps.Keys(model)) {
				if k >= string(sp.Start) && k < string(sp.End) {
					wantKeys = append(wantKeys, k)
				}
			}
			var gotFwd []string
			if err := tx.LookupRange(sp.Start, sp.End, func(k, v []byte) error {
				if !bytes.Equal(v, model[string(k)]) {
					return fmt.Errorf("forward value mismatch at %x", k)
				}
				gotFwd = append(gotFwd, string(k))
				return nil
			}); err != nil {
				t.Fatalf("step %d LookupRange: %v", step, err)
			}
			if !slices.Equal(gotFwd, wantKeys) {
				t.Fatalf("step %d forward keys mismatch: got %d want %d", step, len(gotFwd), len(wantKeys))
			}

			var gotRev []string
			if err := tx.LookupRangeReverse(sp.Start, sp.End, func(k, v []byte) error {
				if !bytes.Equal(v, model[string(k)]) {
					return fmt.Errorf("reverse value mismatch at %x", k)
				}
				gotRev = append(gotRev, string(k))
				return nil
			}); err != nil {
				t.Fatalf("step %d LookupRangeReverse: %v", step, err)
			}
			slices.Reverse(wantKeys)
			if !slices.Equal(gotRev, wantKeys) {
				t.Fatalf("step %d reverse keys mismatch: got %d want %d", step, len(gotRev), len(wantKeys))
			}
		}
		recount(t, fmt.Sprintf("step %d", step), tx)
	}

	// Request() must emit sorted, disjoint BitmapEdits matching every active edit.
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request() = %v, %v", failure, err)
	}
	for i := 1; i < len(req.BitmapEdits); i++ {
		if bytes.Compare(req.BitmapEdits[i-1].Key, req.BitmapEdits[i].Key) >= 0 {
			t.Fatalf("BitmapEdits not strictly sorted at %d", i)
		}
	}
	for _, e := range req.BitmapEdits {
		if !slices.IsSorted(e.Set) || !slices.IsSorted(e.Clear) {
			t.Fatalf("BitmapEdit offsets unsorted for %x", e.Key)
		}
		for _, off := range e.Set {
			if _, dup := slices.BinarySearch(e.Clear, off); dup {
				t.Fatalf("BitmapEdit offset %d in both Set and Clear for %x", off, e.Key)
			}
		}
	}
}

// TestBitmapDeleteRangeClearsEditsAndElidesEmptyChunks checks that DeleteRange
// removes previously buffered bitmap edits (unwinding Writes bytes), and that
// clearing the last bit of a snapshot chunk elides it from Get/Scan/ScanReverse.
func TestBitmapDeleteRangeClearsEditsAndElidesEmptyChunks(t *testing.T) {
	k1, err := tablekey.BitmapForwardKey(9, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(10)), 0)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := tablekey.BitmapForwardKey(9, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(20)), 0)
	if err != nil {
		t.Fatal(err)
	}
	var ch bitmap.Chunk
	ch.Set(42)
	s := newSnapshot(1)
	s.values[string(k1)] = ch.Encode()

	tx := New(s, &counter{}, request(t))
	// Clear the sole bit in k1 -> elided from Get, Scan, ScanReverse.
	if err := tx.ClearBitmapBit(k1, 42); err != nil {
		t.Fatal(err)
	}
	if tx.WroteNothing() {
		t.Fatal("WroteNothing() = true after ClearBitmapBit, want false")
	}
	if _, found, err := tx.Lookup(k1); err != nil || found {
		t.Fatalf("Lookup(cleared empty chunk) = found=%v, err=%v, want false, nil", found, err)
	}
	sp, err := tablekey.BitmapForwardSpan(9, 2, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := tx.LookupRange(sp.Start, sp.End, func(_, _ []byte) error { seen++; return nil }); err != nil {
		t.Fatal(err)
	}
	if seen != 0 {
		t.Fatalf("forward Scan saw %d chunks after clearing last bit, want 0", seen)
	}
	if err := tx.LookupRangeReverse(sp.Start, sp.End, func(_, _ []byte) error { seen++; return nil }); err != nil {
		t.Fatal(err)
	}
	if seen != 0 {
		t.Fatalf("reverse Scan saw %d chunks after clearing last bit, want 0", seen)
	}

	// Add a bit on k2, then DeleteRange covering both k1 and k2.
	if err := tx.SetBitmapBit(k2, 7); err != nil {
		t.Fatal(err)
	}
	recount(t, "before DeleteRange", tx)
	deleteRange(t, tx, sp.Start, sp.End)
	recount(t, "after DeleteRange", tx)
	if tx.acct.Writes() != 0 {
		t.Fatalf("Writes() after DeleteRange covering all bitmap edits = %d, want 0", tx.acct.Writes())
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	if len(req.BitmapEdits) != 0 {
		t.Fatalf("Request().BitmapEdits after covering DeleteRange = %d, want 0", len(req.BitmapEdits))
	}

	// Post-DeleteRange SetBitmapBit on k1 must start from an empty chunk (not snapshot bit 42).
	if err := tx.SetBitmapBit(k1, 99); err != nil {
		t.Fatal(err)
	}
	val, found, err := tx.Lookup(k1)
	if err != nil || !found {
		t.Fatalf("Lookup after post-DeleteRange SetBitmapBit = found=%v, err=%v", found, err)
	}
	dec, err := bitmap.DecodeChunk(val)
	if err != nil {
		t.Fatal(err)
	}
	if dec.Contains(42) || !dec.Contains(99) || dec.Cardinality() != 1 {
		t.Fatalf("post-DeleteRange chunk has bit42=%v bit99=%v card=%d, want false true 1", dec.Contains(42), dec.Contains(99), dec.Cardinality())
	}
	recount(t, "after post-DeleteRange SetBitmapBit", tx)
}

// TestBitmapWritesMaxEnforcement verifies exact WritesMax boundary enforcement
// for SetBitmapBit / ClearBitmapBit and that rejected edits leave Writes and
// Recount() consistent.
func TestBitmapWritesMaxEnforcement(t *testing.T) {
	k, err := tablekey.BitmapForwardKey(5, 1, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	chunkCharge := len(k) + bitmap.ChunkBitmapEncodedBytes

	for _, over := range []int{0, 1} {
		tx := New(newSnapshot(1), &counter{}, request(t))
		padKey := []byte("pad")
		padVal := make([]byte, account.WritesMax-len(padKey)-chunkCharge+over)
		if err := tx.Put(padKey, padVal); err != nil {
			t.Fatal(err)
		}
		recount(t, "after pad", tx)

		err := tx.SetBitmapBit(k, 10)
		recount(t, fmt.Sprintf("after SetBitmapBit over=%d", over), tx)
		if over == 0 {
			if err != nil {
				t.Fatalf("SetBitmapBit at exact WritesMax failed: %v", err)
			}
			// Additional bit on the same chunk adds 0 write bytes and succeeds.
			if err := tx.SetBitmapBit(k, 11); err != nil {
				t.Fatalf("second SetBitmapBit on same chunk failed: %v", err)
			}
			if err := tx.ClearBitmapBit(k, 10); err != nil {
				t.Fatalf("ClearBitmapBit on same chunk failed: %v", err)
			}
			recount(t, "after same-chunk edits", tx)
		} else {
			wantReason(t, "SetBitmapBit 1 byte over WritesMax", err, reasons.TxTooLarge)
			if tx.Wrote(k) {
				t.Fatalf("tx kept rejected bitmap edit for %x", k)
			}
		}
	}
}

// TestTakeRowIDMonotonicExhaustionAndNoSaveNumbers verifies TakeRowID allocates
// monotonic IDs 1..math.MaxUint64, returns VALUE_OUT_OF_RANGE past MaxUint64,
// translates CounterDeleted to TX_CONFLICT, omits row ID counters from Unsaved()
// (no SaveNumbers on interactive transactions), and emits the counter mark on
// Request().
func TestTakeRowIDMonotonicExhaustionAndNoSaveNumbers(t *testing.T) {
	lead := &counter{}
	tx := New(newSnapshot(1), lead, request(t))

	id1, err := tx.TakeRowID(catalog.ObjectID(11), keyspace.ForTenant(typestest.TenantTypeID, "t1"))
	if err != nil || id1 != 1 {
		t.Fatalf("first TakeRowID = %d, %v, want 1, nil", id1, err)
	}
	id2, err := tx.TakeRowID(catalog.ObjectID(11), keyspace.ForTenant(typestest.TenantTypeID, "t1"))
	if err != nil || id2 != 2 {
		t.Fatalf("second TakeRowID = %d, %v, want 2, nil", id2, err)
	}
	if saves := tx.Unsaved(); len(saves) != 0 {
		t.Fatalf("Unsaved() after TakeRowID = %d saves, want 0 (internal row IDs must not call SaveNumbers)", len(saves))
	}
	if tx.WroteNothing() {
		t.Fatal("WroteNothing() = true after TakeRowID, want false")
	}
	recount(t, "after TakeRowID", tx)

	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request() = %v, %v", failure, err)
	}
	ctrKey, err := tablekey.RowIdCounterKey(11, keyspace.ForTenant(typestest.TenantTypeID, "t1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(req.Marks) != 1 || !bytes.Equal(req.Marks[0].Key, ctrKey) || req.Marks[0].Value != commitrequest.Counter {
		t.Fatalf("Request().Marks = %+v, want 1 Counter mark for %x", req.Marks, ctrKey)
	}

	// Exhaustion past math.MaxUint64 returns VALUE_OUT_OF_RANGE.
	exhaustLead := &counter{numbers: map[string]uint64{string(ctrKey): math.MaxUint64}}
	txMax := New(newSnapshot(1), exhaustLead, request(t))
	_, err = txMax.TakeRowID(catalog.ObjectID(11), keyspace.ForTenant(typestest.TenantTypeID, "t1"))
	wantReason(t, "TakeRowID past math.MaxUint64", err, reasons.ValueOutOfRange)
	recount(t, "after TakeRowID exhaustion", txMax)

	// CounterDeleted translates to TX_CONFLICT joined with CounterDeleted.
	delLead := &deletedCounterLeader{deletedAt: 5}
	txDel := New(newSnapshot(1), delLead, request(t))
	_, err = txDel.TakeRowID(catalog.ObjectID(11), keyspace.ForTenant(typestest.TenantTypeID, "t1"))
	wantReason(t, "TakeRowID after counter deletion", err, reasons.TxConflict)
	var cd commitrequest.CounterDeleted
	if !errors.As(err, &cd) || cd.Deleted != 5 {
		t.Fatalf("CounterDeleted error = %v, want Deleted=5", err)
	}
}

type deletedCounterLeader struct {
	deletedAt logentry.LSN
}

func (d *deletedCounterLeader) NewObjectID() (uint64, error) { return 1, nil }
func (d *deletedCounterLeader) TakeNumber(context.Context, commitrequest.Mark, uint64, uint64, logentry.LSN) (uint64, error) {
	return 0, commitrequest.CounterDeleted{Deleted: d.deletedAt}
}
func (d *deletedCounterLeader) TakeNumbersIfMatch(context.Context, []commitrequest.CounterTake, logentry.LSN) (commitrequest.CounterTakeResult, error) {
	return commitrequest.CounterTakeResult{}, commitrequest.CounterDeleted{Deleted: d.deletedAt}
}
