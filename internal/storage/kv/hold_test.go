package kv_test

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// scanAll returns the keys and the values of s, one after another.
func scanAll(t *testing.T, s kv.Store) [][]byte {
	t.Helper()
	var out [][]byte
	if err := s.Scan(nil, nil, func(key, value []byte) error {
		out = append(out, bytes.Clone(key), bytes.Clone(value))
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	return out
}

// TestADurableCopyOpensAtTheStateThatItHolds holds the durable state of a
// store, and then writes, flushes, and merges more. The files of the copy
// stay on the disk. A directory that holds the manifest of the copy under
// its name, and the files of the copy, opens at the durable state of the
// copy. After Close, HoldDurable fails.
func TestADurableCopyOpensAtTheStateThatItHolds(t *testing.T) {
	fsys := vfs.NewMem()
	ex := backgroundtest.New(t, clock.Real{})
	o := kv.Options{Clock: clock.Real{}, Group: keyspace.Group, Executor: ex}
	s, err := kv.Open(fsys, "kv", o)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeKeys(t, s, 0, 50)
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	want := scanAll(t, s)
	c, err := s.HoldDurable()
	if err != nil {
		t.Fatalf("HoldDurable: %v", err)
	}
	if string(c.Applied) != "batch 49" {
		t.Errorf("the applied record of the copy is %q, want %q", c.Applied, "batch 49")
	}
	for i := range 4 {
		writeKeys(t, s, i*10, 30)
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		ex.RunUntilQuiet()
	}
	if err := vfs.MkdirAll(fsys, "copy"); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	put := func(name string, data []byte) {
		f, err := fsys.Create(filepath.Join("copy", name))
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := f.Write(data); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	put(c.ManifestName, c.Manifest)
	for _, f := range c.Files {
		data, err := vfs.ReadFile(fsys, filepath.Join("kv", f.Name))
		if err != nil {
			t.Fatalf("the file %s of the copy is not on the disk: %v", f.Name, err)
		}
		if int64(len(data)) != f.Size {
			t.Fatalf("the file %s has %d bytes, and the copy names %d", f.Name, len(data), f.Size)
		}
		put(f.Name, data)
	}
	if err := c.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	copied, err := kv.Open(fsys, "copy", o)
	if err != nil {
		t.Fatalf("Open of the copy: %v", err)
	}
	if applied, err := copied.Applied(); err != nil || string(applied) != "batch 49" {
		t.Errorf("the copy opens with the applied record %q (%v), want %q", applied, err, "batch 49")
	}
	got := scanAll(t, copied)
	if len(got) != len(want) {
		t.Fatalf("the copy holds %d keys and values, want %d", len(got), len(want))
	}
	for i := range got {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("item %d of the copy is %q, want %q", i, got[i], want[i])
		}
	}
	if err := errors.Join(copied.Close(), s.Close()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := s.HoldDurable(); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("HoldDurable after Close returned %v, want %v", err, kv.ErrClosed)
	}
}
