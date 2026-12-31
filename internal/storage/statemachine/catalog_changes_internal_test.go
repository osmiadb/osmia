package statemachine

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func openInternalMachine(t *testing.T) *Machine {
	t.Helper()
	m, err := Open(vfs.NewMem(), "state", Options{
		Tables: kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return m
}

func applyInternal(t *testing.T, m *Machine, at time.Time, muts ...logentry.Mutation) {
	t.Helper()
	lsn := m.AppliedLSN() + 1
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(at),
		Mutations:  muts,
	})
	if err != nil {
		t.Fatalf("EncodeEntry(%d): %v", lsn, err)
	}
	if err := m.Apply(lsn, data); err != nil {
		t.Fatalf("Apply(%d): %v", lsn, err)
	}
}

func TestCatRingLazyAllocationAndZeroSlotVisit(t *testing.T) {
	base := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	m := openInternalMachine(t)
	if m.views.cat.buf != nil || m.views.cat.count != 0 {
		t.Fatalf("new machine catRing = (len=%d, count=%d, nil=%t), want nil empty", len(m.views.cat.buf), m.views.cat.count, m.views.cat.buf == nil)
	}

	rows := tablekey.TableRowGroupSpan(1)
	for i := range 5 {
		applyInternal(t, m, base.Add(time.Duration(i+1)*time.Microsecond),
			logentry.TablePut{Key: fmt.Appendf(nil, "%sr%d", rows.Start, i), Value: []byte("v")},
		)
	}
	applyInternal(t, m, base.Add(10*time.Microsecond),
		logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End},
	)
	if m.views.cat.buf != nil || m.views.cat.count != 0 {
		t.Fatalf("after data-only writes, catRing = (len=%d, count=%d, nil=%t), want nil empty", len(m.views.cat.buf), m.views.cat.count, m.views.cat.buf == nil)
	}

	v, err := m.Views().View()
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Errorf("View.Close: %v", err)
		}
	}()

	// Same LSN visits zero slots.
	keys, visited, ok := m.views.cat.changesSince(v.LSN(), v.LSN())
	if !ok || keys != nil || visited != 0 {
		t.Fatalf("changesSince(at, at) = (keys=%v, visited=%d, ok=%t), want (nil, 0, true)", keys, visited, ok)
	}
	// Earlier LSN with empty ring visits zero slots and reports unchanged.
	keys, visited, ok = m.views.cat.changesSince(0, v.LSN())
	if !ok || keys != nil || visited != 0 {
		t.Fatalf("changesSince(0, %d) on empty ring = (keys=%v, visited=%d, ok=%t), want (nil, 0, true)", v.LSN(), keys, visited, ok)
	}

	// Recording one catalog key allocates only what is needed, not full cap.
	desc := keyspace.DescriptorKey(1)
	applyInternal(t, m, base.Add(20*time.Microsecond),
		logentry.TablePut{Key: desc, Value: []byte("d")},
	)
	if m.views.cat.buf == nil || m.views.cat.count != 1 || cap(m.views.cat.buf) >= catalogChangeCap {
		t.Fatalf("after 1 catalog write, catRing = (len=%d, cap=%d, count=%d)", len(m.views.cat.buf), cap(m.views.cat.buf), m.views.cat.count)
	}

	// resetAt drops the backing slice and advances floor.
	m.views.cat.resetAt(100)
	if m.views.cat.buf != nil || m.views.cat.head != 0 || m.views.cat.count != 0 || m.views.cat.floor != 100 {
		t.Fatalf("after resetAt(100), catRing = %+v", m.views.cat)
	}
}

func TestCatRingCapacityBoundsAndOverflowReset(t *testing.T) {
	var r catRing
	exact := make([][]byte, catalogChangeCap)
	for i := range exact {
		exact[i] = keyspace.DescriptorKey(ids.ObjectID(i + 1))
	}
	r.record(1, exact, false)
	if r.count != catalogChangeCap || len(r.buf) != catalogChangeCap || cap(r.buf) > catalogChangeCap || r.floor != 0 {
		t.Fatalf("after exact cap record, count=%d len=%d cap=%d floor=%d", r.count, len(r.buf), cap(r.buf), r.floor)
	}
	got, visited, ok := r.changesSince(0, 1)
	if !ok || visited != catalogChangeCap || len(got) != catalogChangeCap {
		t.Fatalf("changesSince(0, 1) = (len=%d, visited=%d, ok=%t), want (%d, %d, true)", len(got), visited, ok, catalogChangeCap, catalogChangeCap)
	}
	for i := range exact {
		if !bytes.Equal(got[i], exact[i]) {
			t.Fatalf("key[%d] = %x, want %x", i, got[i], exact[i])
		}
	}

	// Recording one more key wraps in place without growing cap(r.buf).
	// Mutating the caller's slice after record must not alter the stored key.
	extra := keyspace.DescriptorKey(ids.ObjectID(catalogChangeCap + 1))
	extraCopy := bytes.Clone(extra)
	r.record(2, [][]byte{extraCopy}, false)
	extraCopy[0] ^= 0xff
	if r.count != catalogChangeCap || len(r.buf) != catalogChangeCap || cap(r.buf) > catalogChangeCap || r.floor != 1 || r.head != 1 {
		t.Fatalf("after wrap, count=%d len=%d cap=%d floor=%d head=%d", r.count, len(r.buf), cap(r.buf), r.floor, r.head)
	}
	if _, _, ok := r.changesSince(0, 2); ok {
		t.Fatal("changesSince(0, 2) returned ok=true after eviction to floor=1")
	}
	got, visited, ok = r.changesSince(1, 2)
	if !ok || visited != 2 || len(got) != 1 || !bytes.Equal(got[0], extra) {
		t.Fatalf("changesSince(1, 2) = (keys=%x, visited=%d, ok=%t), want ([%x], 2, true)", got, visited, ok, extra)
	}

	// A single entry exceeding catalogChangeCap resets the ring at its LSN.
	overflow := slices.Concat(exact, [][]byte{extra})
	r.record(3, overflow, false)
	if r.buf != nil || r.count != 0 || r.head != 0 || r.floor != 3 {
		t.Fatalf("after overflow record, ring = %+v", r)
	}
	if _, _, ok := r.changesSince(2, 3); ok {
		t.Fatal("changesSince(2, 3) returned ok=true after overflow reset at 3")
	}
	if got, visited, ok := r.changesSince(3, 3); !ok || got != nil || visited != 0 {
		t.Fatalf("changesSince(3, 3) = (%v, %d, %t), want (nil, 0, true)", got, visited, ok)
	}
}

func TestCatRingChangesSinceWorkIsFlatInCatalogSize(t *testing.T) {
	sizes := workmeter.Sizes{Small: 20, Large: 200}
	base := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	rows := tablekey.TableRowGroupSpan(1)

	workmeter.Check(t, "catRing slot visits", sizes, workmeter.Flat{}, func(n int) uint64 {
		m := openInternalMachine(t)
		ts := base
		nextTime := func() time.Time {
			ts = ts.Add(time.Microsecond)
			return ts
		}
		for i := range n {
			applyInternal(t, m, nextTime(),
				logentry.TablePut{Key: keyspace.DescriptorKey(ids.ObjectID(i + 1)), Value: []byte("base")},
			)
		}
		v1, err := m.Views().View()
		if err != nil {
			t.Fatalf("View v1 (n=%d): %v", n, err)
		}
		from := v1.LSN()
		if err := v1.Close(); err != nil {
			t.Fatalf("v1.Close (n=%d): %v", n, err)
		}

		wantKey := keyspace.DescriptorKey(ids.ObjectID(n + 1))
		applyInternal(t, m, nextTime(),
			logentry.TablePut{Key: wantKey, Value: []byte("delta")},
		)
		for i := range n {
			applyInternal(t, m, nextTime(),
				logentry.TablePut{Key: fmt.Appendf(nil, "%sr%d", rows.Start, i), Value: []byte("row")},
			)
		}
		v2, err := m.Views().View()
		if err != nil {
			t.Fatalf("View v2 (n=%d): %v", n, err)
		}
		defer func() {
			if err := v2.Close(); err != nil {
				t.Errorf("v2.Close (n=%d): %v", n, err)
			}
		}()

		m.views.mu.Lock()
		got, visited, ok := m.views.cat.changesSince(from, v2.LSN())
		m.views.mu.Unlock()
		if !ok || visited <= 0 || len(got) != 1 || !bytes.Equal(got[0], wantKey) {
			t.Fatalf("n=%d: changesSince(%d, %d) = (keys=%x, visited=%d, ok=%t), want ([%x], >0, true)", n, from, v2.LSN(), got, visited, ok, wantKey)
		}

		pubKeys, pubOK := v2.CatalogChangesSince(from)
		if !pubOK || len(pubKeys) != 1 || !bytes.Equal(pubKeys[0], wantKey) {
			t.Fatalf("n=%d: View.CatalogChangesSince(%d) = (%x, %t), want ([%x], true)", n, from, pubKeys, pubOK, wantKey)
		}
		return uint64(visited)
	})
}
