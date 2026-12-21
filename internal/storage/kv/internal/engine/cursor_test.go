package engine

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// cursorRange returns the range from lower up to upper of the tests of the
// cursor. An empty upper is after every key.
func cursorRange(lower, upper string) base.Range {
	r := base.Range{Lower: []byte(lower), Upper: base.NoUpper()}
	if upper != "" {
		r.Upper = base.UpperAt([]byte(upper))
	}
	return r
}

// walked returns the keys and the values that scan gives for r.
func walked(t *testing.T, scan func(base.Range, func(k, v []byte) error) error, r base.Range) []string {
	t.Helper()
	var got []string
	if err := scan(r, func(k, v []byte) error {
		got = append(got, string(k)+"="+string(v))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

// A Cursor reads each range as Scan of its snapshot reads it: the newest
// place of each key, in the memtables and in the runs, forward and back,
// and not the batches after its snapshot.
func TestACursorReadsEachRangeAsItsSnapshot(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	var ops []memtable.Op
	for i := range 60 {
		ops = append(ops, set(fmt.Sprintf("k%03d", i), "run1"))
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	mustWrite(t, e, "", set("k010", "run2"), del("k011"), set("k0105", "run2"))
	mustFlush(t, e)
	mustWrite(t, e, "", set("k020", "mem"), del("k021"), memtable.DeleteRange(cursorRange("k030", "k035")))
	snap := mustView(t, e)
	c, err := snap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, e, "", set("k012", "later"), del("k040"))
	for _, r := range [][2]string{
		{"k009", "k013"}, {"k010", "k011"}, {"k019", "k023"}, {"k028", "k037"},
		{"k050", "k050"}, {"k055", ""}, {"k000", "k002"}, {"k039", "k041"}, {"z", ""},
	} {
		rng := cursorRange(r[0], r[1])
		want := walked(t, snap.Scan, rng)
		if got := walked(t, c.Scan, rng); !slices.Equal(got, want) {
			t.Errorf("the cursor reads %q in [%q, %q), want %q as its snapshot", got, r[0], r[1], want)
		}
		wantRev := slices.Clone(want)
		slices.Reverse(wantRev)
		if got := walked(t, snap.ScanReverse, rng); !slices.Equal(got, wantRev) {
			t.Errorf("the snapshot reverse-reads %q in [%q, %q), want %q", got, r[0], r[1], wantRev)
		}
		if got := walked(t, c.ScanReverse, rng); !slices.Equal(got, wantRev) {
			t.Errorf("the cursor reverse-reads %q in [%q, %q), want %q", got, r[0], r[1], wantRev)
		}
	}
	stop := errors.New("stop")
	if err := c.Scan(all, func([]byte, []byte) error { return stop }); !errors.Is(err, stop) {
		t.Errorf("a read whose function failed = %v, want its error", err)
	}
	if err := c.ScanReverse(all, func([]byte, []byte) error { return stop }); !errors.Is(err, stop) {
		t.Errorf("a reverse read whose function failed = %v, want its error", err)
	}
	if got := walked(t, c.Scan, cursorRange("k000", "k001")); !slices.Equal(got, []string{"k000=run1"}) {
		t.Errorf("after a read whose function failed, the cursor reads %q, want k000", got)
	}
	if got := walked(t, c.ScanReverse, cursorRange("k059", "")); !slices.Equal(got, []string{"k059=run1"}) {
		t.Errorf("after a reverse read whose function failed, the cursor reverse-reads %q, want k059", got)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

// After the Close of a Cursor, its reads and a second Close return
// ErrClosed. After the Close of its snapshot, a read returns ErrClosed, and
// so does a new Cursor of the snapshot.
func TestACursorAfterCloseReturnsErrClosed(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "", set("a", "1"))
	snap, err := e.View()
	if err != nil {
		t.Fatal(err)
	}
	closed, err := snap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	open, err := snap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	calls := map[string]error{
		"a read after Close":         closed.Scan(all, func([]byte, []byte) error { return nil }),
		"a reverse read after Close": closed.ScanReverse(all, func([]byte, []byte) error { return nil }),
		"a second Close":             closed.Close(),
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	calls["a read after the Close of the snapshot"] = open.Scan(all, func([]byte, []byte) error { return nil })
	calls["a reverse read after the Close of the snapshot"] = open.ScanReverse(all, func([]byte, []byte) error { return nil })
	_, calls["a Cursor of a closed snapshot"] = snap.Cursor()
	for name, err := range calls {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("%s = %v, want %v", name, err, ErrClosed)
		}
	}
	if err := open.Close(); err != nil {
		t.Errorf("the Close of a cursor after the Close of its snapshot = %v, want nil", err)
	}
}

// TestScanReverseHandlesEmptyKeyAndNilBounds checks empty key, nil bounds,
// single-key ranges, multi-block boundaries, shadowed versions across levels,
// and range deletions hiding older keys on Engine, Snapshot, and Cursor.
func TestScanReverseHandlesEmptyKeyAndNilBounds(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	var ops []memtable.Op
	ops = append(ops, set("", "empty-v1"))
	for i := range 80 {
		ops = append(ops, set(fmt.Sprintf("k%03d", i), "v1"))
	}
	mustWrite(t, e, "", ops...)
	mustFlush(t, e)
	// Shadow across levels and delete some keys.
	mustWrite(t, e, "",
		set("", "empty-v2"),
		set("k000", "v2"),
		del("k001"),
		set("k079", "v2"),
	)
	mustFlush(t, e)
	// Range deletion in memtable hiding older flushed keys, plus a newer write.
	mustWrite(t, e, "",
		memtable.DeleteRange(base.Range{Lower: []byte("k010"), Upper: base.UpperAt([]byte("k070"))}),
		set("k040", "v3"),
	)
	snap := mustView(t, e)
	c, err := snap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	ranges := []base.Range{
		{Lower: nil, Upper: base.NoUpper()},
		{Lower: []byte{}, Upper: base.NoUpper()},
		{Lower: nil, Upper: base.UpperAt([]byte{})},
		{Lower: []byte{}, Upper: base.UpperAt([]byte{})},
		{Lower: nil, Upper: base.UpperAt([]byte{0})},
		{Lower: []byte("k040"), Upper: base.UpperAt(base.KeyAfter([]byte("k040")))},
		{Lower: []byte("k010"), Upper: base.UpperAt([]byte("k070"))},
		{Lower: []byte("k050"), Upper: base.UpperAt([]byte("k020"))},
		{Lower: []byte("k005"), Upper: base.UpperAt([]byte("k075"))},
	}
	for _, r := range ranges {
		want := walked(t, e.Scan, r)
		slices.Reverse(want)
		if got := walked(t, e.ScanReverse, r); !slices.Equal(got, want) {
			t.Errorf("Engine.ScanReverse(%v) = %q, want %q", r, got, want)
		}
		if got := walked(t, snap.ScanReverse, r); !slices.Equal(got, want) {
			t.Errorf("Snapshot.ScanReverse(%v) = %q, want %q", r, got, want)
		}
		if got := walked(t, c.ScanReverse, r); !slices.Equal(got, want) {
			t.Errorf("Cursor.ScanReverse(%v) = %q, want %q", r, got, want)
		}
	}
}

type stubIter struct {
	items    []base.Item
	err      error
	closeErr error
}

func (s *stubIter) First() bool        { return len(s.items) > 0 }
func (s *stubIter) Last() bool         { return len(s.items) > 0 }
func (s *stubIter) SeekGE([]byte) bool { return len(s.items) > 0 }
func (s *stubIter) SeekLT([]byte) bool { return len(s.items) > 0 }
func (s *stubIter) Next() bool         { return false }
func (s *stubIter) Prev() bool         { return false }
func (s *stubIter) Item() base.Item    { return s.items[0] }
func (s *stubIter) Err() error         { return s.err }
func (s *stubIter) Close() error       { return s.closeErr }

// TestCursorDoubleClosePreservesErrAndJoinsCloseErrors verifies that closed is
// tracked separately from c.err and that Close joins errors across all sources.
func TestCursorDoubleClosePreservesErrAndJoinsCloseErrors(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "", set("a", "1"))
	snap := mustView(t, e)
	defer func() {
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
	}()

	clean, err := snap.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	if got := walked(t, clean.Scan, all); !slices.Equal(got, []string{"a=1"}) {
		t.Fatalf("clean.Scan = %q, want [a=1]", got)
	}
	if clean.err != nil || clean.closed {
		t.Fatalf("before Close: closed=%t err=%v, want false and nil", clean.closed, clean.err)
	}
	if err := clean.Close(); err != nil {
		t.Fatalf("first Close = %v, want nil", err)
	}
	if !clean.closed || clean.err != nil {
		t.Fatalf("after first Close: closed=%t err=%v, want true and nil", clean.closed, clean.err)
	}
	if err := clean.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close = %v, want %v", err, ErrClosed)
	}
	if !clean.closed || clean.err != nil {
		t.Fatalf("after second Close: closed=%t err=%v, want true and nil", clean.closed, clean.err)
	}

	errIO := errors.New("source read failed")
	errClose1 := errors.New("source 1 close failed")
	errClose2 := errors.New("source 2 close failed")
	broken := &Cursor{
		s: snap,
		w: walker{e: e, state: snap.state},
		m: newMerge([]base.Iterator{
			&stubIter{err: errIO, closeErr: errClose1},
			&stubIter{closeErr: errClose2},
		}, false),
	}
	if err := broken.Scan(all, func([]byte, []byte) error { return nil }); !errors.Is(err, errIO) {
		t.Fatalf("broken.Scan = %v, want %v", err, errIO)
	}
	cerr := broken.Close()
	if !errors.Is(cerr, errClose1) || !errors.Is(cerr, errClose2) {
		t.Fatalf("broken.Close = %v, want both %v and %v", cerr, errClose1, errClose2)
	}
	if !broken.closed || !errors.Is(broken.err, errIO) || errors.Is(broken.err, ErrClosed) {
		t.Fatalf("after first Close on failed cursor: closed=%t err=%v, want true and %v", broken.closed, broken.err, errIO)
	}
	if err := broken.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close on failed cursor = %v, want %v", err, ErrClosed)
	}
	if !errors.Is(broken.err, errIO) || errors.Is(broken.err, ErrClosed) {
		t.Fatalf("after second Close on failed cursor: err=%v, want %v without ErrClosed", broken.err, errIO)
	}
	if err := broken.Scan(all, func([]byte, []byte) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after Close on failed cursor = %v, want %v", err, ErrClosed)
	}
}

func TestCursorScanJoinsMultipleSourceErrors(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	snap := mustView(t, e)
	defer func() {
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	cases := []struct {
		name string
		rev  bool
		scan func(*Cursor) error
	}{
		{
			name: "Scan",
			scan: func(c *Cursor) error { return c.Scan(all, func([]byte, []byte) error { return nil }) },
		},
		{
			name: "ScanReverse",
			rev:  true,
			scan: func(c *Cursor) error { return c.ScanReverse(all, func([]byte, []byte) error { return nil }) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err1 := errors.New("source 1 failed")
			err2 := errors.New("source 2 failed")
			c := &Cursor{
				s: snap,
				w: walker{e: e, state: snap.state},
				m: newMerge([]base.Iterator{
					&stubIter{items: []base.Item{{Key: []byte("a"), Kind: base.KindValue}}, err: err1},
					&stubIter{items: []base.Item{{Key: []byte("b"), Kind: base.KindValue}}, err: err2},
				}, tc.rev),
			}
			if err := tc.scan(c); err == nil {
				t.Fatalf("%s = nil, want a source error", tc.name)
			}
			if !errors.Is(c.err, err1) || !errors.Is(c.err, err2) {
				t.Fatalf("%s recorded c.err = %v, want both %v and %v", tc.name, c.err, err1, err2)
			}
			if err := tc.scan(c); !errors.Is(err, err1) || !errors.Is(err, err2) {
				t.Fatalf("second %s = %v, want both %v and %v", tc.name, err, err1, err2)
			}
			if err := c.Close(); err != nil {
				t.Fatalf("Close = %v, want nil", err)
			}
		})
	}
}
