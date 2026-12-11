package kv_test

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// view returns a View of s, and fails the test on an error.
func view(t *testing.T, s kv.Store) kv.View {
	t.Helper()
	v, err := s.View()
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	return v
}

// readAll returns each pair that r reads, in the order of the keys.
func readAll(r kv.Reader) ([]pair, error) {
	var got []pair
	err := r.Scan(nil, nil, func(k, v []byte) error {
		got = append(got, pair{string(k), string(v)})
		return nil
	})
	return got, err
}

// TestViewReadsTheStoreAsItWasWhenTheViewWasTaken takes a View, and then
// writes a batch that replaces a value, deletes a key, and deletes a range
// with a write after the delete in the range. After a flush moves the data to
// the files of the disk, the View still reads the keys, the values, and the
// applied record of the first batch, and the Store reads those of the second.
func TestViewReadsTheStoreAsItWasWhenTheViewWasTaken(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	var first kv.Batch
	for _, k := range []string{"a", "b", "c", "c\x00", "d"} {
		first.Set([]byte(k), []byte("1"))
	}
	first.SetApplied([]byte("first"))
	write(t, s, &first)
	v := view(t, s)
	defer func() {
		if err := v.Close(); err != nil {
			t.Errorf("Close of the View: %v", err)
		}
	}()

	var second kv.Batch
	second.Set([]byte("a"), []byte("2"))
	second.Delete([]byte("b"))
	second.DeleteRange([]byte("c"), []byte("e"))
	second.Set([]byte("d"), []byte("2"))
	second.Set([]byte("e"), []byte("2"))
	second.SetApplied([]byte("second"))
	write(t, s, &second)
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	cases := []struct {
		name    string
		r       kv.Reader
		applied func() ([]byte, error)
		want    []pair
		record  string
	}{
		{"the View", v, v.Applied, []pair{{"a", "1"}, {"b", "1"}, {"c", "1"}, {"c\x00", "1"}, {"d", "1"}}, "first"},
		{"the Store", s, s.Applied, []pair{{"a", "2"}, {"d", "2"}, {"e", "2"}}, "second"},
	}
	for _, c := range cases {
		got, err := readAll(c.r)
		if err != nil {
			t.Fatalf("Scan of %s: %v", c.name, err)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("Scan of %s gave %q, want %q", c.name, got, c.want)
		}
		var rev []pair
		if err := c.r.ScanReverse(nil, nil, func(k, v []byte) error {
			rev = append(rev, pair{string(k), string(v)})
			return nil
		}); err != nil {
			t.Fatalf("ScanReverse of %s: %v", c.name, err)
		}
		wantRev := slices.Clone(c.want)
		slices.Reverse(wantRev)
		if !slices.Equal(rev, wantRev) {
			t.Errorf("ScanReverse of %s gave %q, want %q", c.name, rev, wantRev)
		}
		for _, p := range c.want {
			value, found, err := c.r.Get([]byte(p.key))
			if err != nil || !found || string(value) != p.value {
				t.Errorf("Get(%q) of %s = %q, %t, %v, want %q", p.key, c.name, value, found, err, p.value)
			}
		}
		if record, err := c.applied(); err != nil || string(record) != c.record {
			t.Errorf("Applied of %s = %q, %v, want %q", c.name, record, err, c.record)
		}
	}
	if value, found, err := v.Get([]byte("e")); err != nil || found {
		t.Errorf("Get(\"e\") of the View = %q, %t, %v, want no value", value, found, err)
	}
	var keys []string
	if err := v.Scan([]byte("b"), []byte("d"), func(k, _ []byte) error {
		keys = append(keys, string(k))
		return nil
	}); err != nil {
		t.Fatalf("Scan of the View from b up to d: %v", err)
	}
	if want := []string{"b", "c", "c\x00"}; !slices.Equal(keys, want) {
		t.Errorf("Scan of the View from b up to d gave the keys %q, want %q", keys, want)
	}

	later := view(t, s)
	got, err := readAll(later)
	if err != nil {
		t.Fatalf("Scan of a later View: %v", err)
	}
	if want := cases[1].want; !slices.Equal(got, want) {
		t.Errorf("a View after the second batch reads %q, want %q", got, want)
	}
	if err := later.Close(); err != nil {
		t.Errorf("Close of the later View: %v", err)
	}
}

// TestAViewOfAnEmptyStoreHasNoAppliedRecord takes a View of a Store that got
// no batch.
func TestAViewOfAnEmptyStoreHasNoAppliedRecord(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	v := view(t, s)
	if record, err := v.Applied(); err != nil || record != nil {
		t.Errorf("Applied of a View of an empty Store = %q, %v, want nil", record, err)
	}
	if got, err := readAll(v); err != nil || got != nil {
		t.Errorf("Scan of a View of an empty Store gave %q, %v, want no key", got, err)
	}
	if err := v.Close(); err != nil {
		t.Errorf("Close of the View: %v", err)
	}
}

// viewCalls returns the error of each method of v that reads.
func viewCalls(v kv.View) map[string]error {
	return map[string]error{
		"Get":         func() error { _, _, err := v.Get([]byte("a")); return err }(),
		"Scan":        v.Scan(nil, nil, func([]byte, []byte) error { return nil }),
		"ScanReverse": v.ScanReverse(nil, nil, func([]byte, []byte) error { return nil }),
		"Applied":     func() error { _, err := v.Applied(); return err }(),
	}
}

func TestViewFailsAfterItsClose(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	v := view(t, s)
	if err := v.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	calls := viewCalls(v)
	calls["Close"] = v.Close()
	for name, err := range calls {
		if !errors.Is(err, kv.ErrClosed) {
			t.Errorf("%s after Close of the View returned %v, want %v", name, err, kv.ErrClosed)
		}
	}
}

// TestCloseOfTheStoreClosesItsViews closes a Store while a View of it is
// open. The Close succeeds, and the View and the Store then fail with
// ErrClosed.
func TestCloseOfTheStoreClosesItsViews(t *testing.T) {
	s, err := openStore(t)(vfs.NewMem(), "kv", kv.Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var b kv.Batch
	b.Set([]byte("a"), []byte("1"))
	write(t, s, &b)
	v := view(t, s)
	if err := s.Close(); err != nil {
		t.Fatalf("Close of the Store with an open View: %v", err)
	}
	calls := viewCalls(v)
	calls["Close"] = v.Close()
	calls["View"] = func() error { _, err := s.View(); return err }()
	for name, err := range calls {
		if !errors.Is(err, kv.ErrClosed) {
			t.Errorf("%s after Close of the Store returned %v, want %v", name, err, kv.ErrClosed)
		}
	}
}

// TestViewsReadWholeBatchesWhileTheStoreWrites writes batches while other
// goroutines take Views and read them. Each batch deletes every key, writes
// its number to each of a few keys, and has its number as the applied
// record. So each View reads one batch whole: every key, and the record,
// hold the same number.
func TestViewsReadWholeBatchesWhileTheStoreWrites(t *testing.T) {
	const batches, readers, viewsPerReader, keys = 200, 4, 50, 5
	s := open(t, openStore(t), vfs.NewMem())
	err := testworkers.Start(1+readers, func(i int) error {
		if i == 0 {
			for n := range batches {
				var b kv.Batch
				b.DeleteRange(nil, nil)
				for k := range keys {
					b.Set(fmt.Appendf(nil, "k%d", k), strconv.AppendInt(nil, int64(n), 10))
				}
				b.SetApplied(strconv.AppendInt(nil, int64(n), 10))
				if err := s.Write(&b); err != nil {
					return fmt.Errorf("Write of batch %d: %w", n, err)
				}
			}
			return nil
		}
		for range viewsPerReader {
			if err := checkWholeBatch(s, keys); err != nil {
				return err
			}
		}
		return nil
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
}

// checkWholeBatch takes a View of s, and fails when the View does not read
// one batch whole: the same number in the applied record and at each of the
// keys, or no record and no key.
func checkWholeBatch(s kv.Store, keys int) (err error) {
	v, err := s.View()
	if err != nil {
		return fmt.Errorf("View: %w", err)
	}
	defer func() {
		if cerr := v.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("Close of the View: %w", cerr))
		}
	}()
	record, err := v.Applied()
	if err != nil {
		return fmt.Errorf("Applied: %w", err)
	}
	got, err := readAll(v)
	if err != nil {
		return fmt.Errorf("Scan: %w", err)
	}
	var want []pair
	if record != nil {
		for k := range keys {
			want = append(want, pair{fmt.Sprintf("k%d", k), string(record)})
		}
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("a View with the applied record %q reads %q, want %q", record, got, want)
	}
	return nil
}
