package kv_test

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// The contract tests check the properties that the package documentation
// states, on the Store that Open opens.

// openStore returns the function that opens the Store on the clock of the
// operating system, with the groups of the keys of the Table / State layer,
// and on one executor of backgroundtest on that clock for the test.
func openStore(t *testing.T) kvtest.Factory {
	ex := backgroundtest.New(t, clock.Real{})
	return func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error) {
		o.Clock, o.Group, o.Executor = clock.Real{}, keyspace.Group, ex
		s, err := kv.Open(fsys, dir, o)
		if err != nil {
			return nil, err
		}
		return s, nil
	}
}

// reclaim is the time after which the space of a deleted range comes back:
// the store rewrites a data file that a deleted range narrowed at
// RewriteStartAge, and waits between the rewrites at the background speed,
// a short time.
const reclaim = storagefixed.RewriteStartAge + time.Minute

// modelFixed returns the fixed values of the model test: small data files
// and blocks, so that a flush writes several files, a small base size, so
// that the steps merge, and no background speed, so that the steps wait for
// no pace, and each step of the runner runs all the steps that have work.
func modelFixed() base.Fixed {
	f := base.LoadFixed(0)
	f.DataFileSizeTarget = 256
	f.DataBlockSizeTarget = 64
	f.BaseSize = 1 << 10
	f.LevelMultiplier = 2
	f.OverlapMax = 4 << 10
	f.BackgroundSpeed = 0
	return f
}

// openStepped returns the function that opens the Store with the fixed
// values f and the groups of the Table / State layer, whose steps the runner
// gives, as openSteppedWith does.
func openStepped(t *testing.T, f base.Fixed) kvtest.Factory {
	return openSteppedWith(t, f, keyspace.Group)
}

// openSteppedWith returns the function that opens the Store with the fixed
// values f and the function of the groups group, on an executor of
// backgroundtest, which runs the steps of the task when the runner asks for
// them. Each Store that it opens reads one Virtual clock, which stands until
// the runner moves it, so the time goes on across the opens.
func openSteppedWith(t *testing.T, f base.Fixed, group func(key []byte) int) kvtest.Factory {
	start := time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)
	v := clock.NewVirtual(kv.NewTestClock(start))
	v.Freeze()
	ex := backgroundtest.New(t, v)
	tl := kv.LiveTimeline{
		ID:     kv.TimelineID{1},
		Now:    func() time.Duration { return max(0, v.Now().Sub(start)) },
		WakeAt: func(rem time.Duration) time.Time { return v.Now().Add(max(0, rem)) },
	}
	return func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error) {
		o.Clock, o.Group, o.Executor = v, group, ex
		if o.Timeline == nil {
			o.Timeline = tl
		}
		s, err := kv.OpenWith(fsys, dir, o, &f)
		if err != nil {
			return nil, err
		}
		return kv.SteppedStore{EngineStore: s, Clock: v, Executor: ex}, nil
	}
}

// open opens a Store with f in the directory "kv" on fsys. It closes the
// Store at the end of the test, unless the test closed it.
func open(t *testing.T, f kvtest.Factory, fsys vfs.FS) kv.Store {
	t.Helper()
	s, err := f(fsys, "kv", kv.Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

// write writes the batch, and fails the test on an error.
func write(t *testing.T, s kv.Store, b *kv.Batch) {
	t.Helper()
	if err := s.Write(b); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

// pair is one key and its value.
type pair struct{ key, value string }

// scan returns the pairs of s from lower up to upper.
func scan(t *testing.T, s kv.Store, lower, upper []byte) []pair {
	t.Helper()
	var got []pair
	if err := s.Scan(lower, upper, func(k, v []byte) error {
		got = append(got, pair{string(k), string(v)})
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return got
}

// checkGet fails the test when the value at key is not want. A nil want
// means no value.
func checkGet(t *testing.T, s kv.Store, key string, want *string) {
	t.Helper()
	v, found, err := s.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	switch {
	case want == nil && found:
		t.Errorf("Get(%q) = %q, want no value", key, v)
	case want != nil && (!found || string(v) != *want):
		t.Errorf("Get(%q) = %q, %t, want %q", key, v, found, *want)
	}
}

func ptr(s string) *string { return &s }

func TestWriteKeepsTheLastWriteOfEachKey(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	var b1 kv.Batch
	b1.Set([]byte("a"), []byte("1"))
	b1.Set([]byte("b"), []byte("1"))
	b1.Set([]byte("a"), []byte("2"))
	b1.Set([]byte(""), []byte(""))
	b1.Set([]byte("c"), nil)
	write(t, s, &b1)
	var b2 kv.Batch
	b2.Delete([]byte("b"))
	b2.Delete([]byte("never"))
	b2.Set([]byte("d"), []byte("1"))
	b2.Delete([]byte("d"))
	write(t, s, &b2)

	checkGet(t, s, "a", ptr("2"))
	checkGet(t, s, "b", nil)
	checkGet(t, s, "", ptr(""))
	checkGet(t, s, "c", ptr(""))
	checkGet(t, s, "d", nil)
	checkGet(t, s, "never", nil)
}

func TestBatchKeepsItsOwnCopy(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	key, value := []byte("k"), []byte("v")
	var b kv.Batch
	b.Set(key, value)
	key[0], value[0] = 'x', 'x'
	write(t, s, &b)
	checkGet(t, s, "k", ptr("v"))
}

func TestScanGivesTheKeysInOrderFromLowerUpToUpper(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	var b kv.Batch
	for _, k := range []string{"b", "a\x00", "c", "", "a", "\xff", "ab"} {
		b.Set([]byte(k), []byte("v"+k))
	}
	write(t, s, &b)
	cases := []struct {
		name         string
		lower, upper []byte
		want         []string
	}{
		{"no bounds", nil, nil, []string{"", "a", "a\x00", "ab", "b", "c", "\xff"}},
		{"a lower bound", []byte("ab"), nil, []string{"ab", "b", "c", "\xff"}},
		{"an upper bound", nil, []byte("ab"), []string{"", "a", "a\x00"}},
		{"both bounds", []byte("a"), []byte("b"), []string{"a", "a\x00", "ab"}},
		{"an empty range", []byte("b"), []byte("b"), nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var keys []string
			for _, p := range scan(t, s, c.lower, c.upper) {
				keys = append(keys, p.key)
				if p.value != "v"+p.key {
					t.Errorf("the value at %q is %q, want %q", p.key, p.value, "v"+p.key)
				}
			}
			if !slices.Equal(keys, c.want) {
				t.Errorf("Scan gave the keys %q, want %q", keys, c.want)
			}
		})
	}
}

// TestDeleteRangeRemovesTheKeysFromLowerUpToUpper deletes ranges, and
// writes keys in a deleted range after the delete in the same batch. The
// range keeps the later writes, and the keys outside the range, and the
// applied record.
func TestDeleteRangeRemovesTheKeysFromLowerUpToUpper(t *testing.T) {
	all := []string{"", "a", "a\x00", "ab", "b", "c", "\xff"}
	cases := []struct {
		name         string
		lower, upper []byte
		want         []string
	}{
		{"no bounds", nil, nil, nil},
		{"a lower bound", []byte("ab"), nil, []string{"", "a", "a\x00"}},
		{"an upper bound", nil, []byte("ab"), []string{"ab", "b", "c", "\xff"}},
		{"both bounds", []byte("a"), []byte("b"), []string{"", "b", "c", "\xff"}},
		{"an empty range", []byte("b"), []byte("b"), all},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := open(t, openStore(t), vfs.NewMem())
			var b kv.Batch
			for _, k := range all {
				b.Set([]byte(k), []byte("v"+k))
			}
			b.SetApplied([]byte("first"))
			write(t, s, &b)
			var del kv.Batch
			del.DeleteRange(c.lower, c.upper)
			write(t, s, &del)
			var keys []string
			for _, p := range scan(t, s, nil, nil) {
				keys = append(keys, p.key)
			}
			if !slices.Equal(keys, c.want) {
				t.Errorf("after DeleteRange, Scan gave the keys %q, want %q", keys, c.want)
			}
			if got, err := s.Applied(); err != nil || string(got) != "first" {
				t.Errorf("Applied = %q, %v after DeleteRange, want \"first\"", got, err)
			}
		})
	}
	t.Run("a write after the delete in the same batch", func(t *testing.T) {
		s := open(t, openStore(t), vfs.NewMem())
		var b kv.Batch
		b.Set([]byte("a"), []byte("1"))
		b.Set([]byte("b"), []byte("1"))
		write(t, s, &b)
		var again kv.Batch
		again.DeleteRange(nil, nil)
		again.Set([]byte("b"), []byte("2"))
		write(t, s, &again)
		if got, want := scan(t, s, nil, nil), []pair{{"b", "2"}}; !slices.Equal(got, want) {
			t.Errorf("Scan gave %q, want %q", got, want)
		}
	})
}

func TestScanStopsAtTheErrorOfItsFunction(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	var b kv.Batch
	b.Set([]byte("a"), nil)
	b.Set([]byte("b"), nil)
	write(t, s, &b)
	stop := errors.New("stop")
	calls := 0
	err := s.Scan(nil, nil, func([]byte, []byte) error {
		calls++
		return stop
	})
	if !errors.Is(err, stop) || calls != 1 {
		t.Errorf("Scan returned %v after %d calls, want %v after 1 call", err, calls, stop)
	}
}

func TestAppliedRecordIsApartFromTheKeys(t *testing.T) {
	s := open(t, openStore(t), vfs.NewMem())
	if got, err := s.Applied(); err != nil || got != nil {
		t.Fatalf("Applied of a new Store = %q, %v, want nil, nil", got, err)
	}
	var b1 kv.Batch
	b1.Set([]byte("a"), []byte("1"))
	b1.SetApplied([]byte("first"))
	write(t, s, &b1)
	// A batch without a record keeps the record of the batch before it.
	var b2 kv.Batch
	b2.Set([]byte("b"), []byte("2"))
	write(t, s, &b2)
	if got, err := s.Applied(); err != nil || string(got) != "first" {
		t.Errorf("Applied = %q, %v, want \"first\", nil", got, err)
	}
	var b3 kv.Batch
	b3.SetApplied([]byte("second"))
	write(t, s, &b3)
	if got, err := s.Applied(); err != nil || string(got) != "second" {
		t.Errorf("Applied = %q, %v, want \"second\", nil", got, err)
	}
	if got, want := scan(t, s, nil, nil), []pair{{"a", "1"}, {"b", "2"}}; !slices.Equal(got, want) {
		t.Errorf("Scan = %q, want %q", got, want)
	}
}

// TestCloseFlushesTheBatches writes batches, closes the Store, and opens it
// again, on a disk in memory and on the disk of the operating system.
func TestCloseFlushesTheBatches(t *testing.T) {
	disks := []struct {
		name string
		fsys vfs.FS
		dir  string
	}{
		{"memory", vfs.NewMem(), "kv"},
		{"operating system", vfs.OS{}, t.TempDir()},
	}
	for _, d := range disks {
		t.Run(d.name, func(t *testing.T) {
			s, err := openStore(t)(d.fsys, d.dir, kv.Options{})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			for i := range 3 {
				var b kv.Batch
				b.Set(fmt.Appendf(nil, "key %d", i), fmt.Appendf(nil, "value %d", i))
				b.SetApplied(fmt.Appendf(nil, "batch %d", i))
				write(t, s, &b)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			s, err = openStore(t)(d.fsys, d.dir, kv.Options{})
			if err != nil {
				t.Fatalf("Open again: %v", err)
			}
			defer func() {
				if err := s.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
			want := []pair{{"key 0", "value 0"}, {"key 1", "value 1"}, {"key 2", "value 2"}}
			if got := scan(t, s, nil, nil); !slices.Equal(got, want) {
				t.Errorf("after Open, Scan = %q, want %q", got, want)
			}
			if got, err := s.Applied(); err != nil || !bytes.Equal(got, []byte("batch 2")) {
				t.Errorf("after Open, Applied = %q, %v, want \"batch 2\", nil", got, err)
			}
		})
	}
}

func TestStoreFailsAfterClose(t *testing.T) {
	s, err := openStore(t)(vfs.NewMem(), "kv", kv.Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var b kv.Batch
	b.Set([]byte("a"), nil)
	calls := map[string]error{
		"Get":     func() error { _, _, err := s.Get([]byte("a")); return err }(),
		"Scan":    s.Scan(nil, nil, func([]byte, []byte) error { return nil }),
		"Write":   s.Write(&b),
		"Applied": func() error { _, err := s.Applied(); return err }(),
		"Flush":   s.Flush(),
		"Close":   s.Close(),
	}
	for name, err := range calls {
		if !errors.Is(err, kv.ErrClosed) {
			t.Errorf("%s after Close returned %v, want %v", name, err, kv.ErrClosed)
		}
	}
}

func TestOnlyOneStoreOpensADirectory(t *testing.T) {
	fsys := vfs.NewMem()
	open(t, openStore(t), fsys)
	if s, err := openStore(t)(fsys, "kv", kv.Options{}); err == nil {
		if cerr := s.Close(); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		t.Fatal("a second Open of the directory succeeded, want an error")
	}
}
