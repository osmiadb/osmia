package kv_test

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// TestAWriteOfAKeyLongerThanTheLargestKeyIsRefused writes a batch with a
// good key and a key of base.MaxKeySize + 1 bytes. The Write returns an error
// with no mark of the disk, which the owner of the Store takes as a defect
// of the DB. The Store takes no part of the batch, does not break, and takes
// the next batches.
func TestAWriteOfAKeyLongerThanTheLargestKeyIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var broke atomic.Bool
		s, ex, _ := openOwned(t, vfs.NewMem(), ownerFixed(), func(error) { broke.Store(true) })
		var b kv.Batch
		b.Set([]byte("good"), []byte("v"))
		b.Set(bytes.Repeat([]byte{'k'}, base.MaxKeySize+1), []byte("v"))
		b.SetApplied([]byte("record"))
		err := s.Write(&b)
		if err == nil || errors.Is(err, diskerr.ErrWriteFailed) || errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("Write of a key of %d bytes = %v, want an error with no mark of the disk", base.MaxKeySize+1, err)
		}
		ex.RunUntilQuiet()
		if broke.Load() {
			t.Fatal("the refused Write broke the Store")
		}
		if v, found, err := s.Get([]byte("good")); err != nil || found {
			t.Fatalf("Get of the good key of the refused batch = %q, %t, %v, want no value", v, found, err)
		}
		writeKeys(t, s, 0, 3)
		flush(t, s)
		if v, found, err := s.Get([]byte("key 00002")); err != nil || !found || len(v) != 40 {
			t.Fatalf("Get after the refusal = %q, %t, %v, want the value of 40 bytes", v, found, err)
		}
	})
}

func TestMaxKeySize4100RoundTripsAndFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, _ := openOwned(t, vfs.NewMem(), ownerFixed(), func(err error) { t.Errorf("unexpected break: %v", err) })
		key := bytes.Repeat([]byte{'m'}, base.MaxKeySize)
		val := []byte("value-4100")
		var b kv.Batch
		b.Set(key, val)
		b.SetApplied([]byte("applied-4100"))
		if err := s.Write(&b); err != nil {
			t.Fatalf("Write of %d-byte key failed: %v", len(key), err)
		}
		if got, found, err := s.Get(key); err != nil || !found || !bytes.Equal(got, val) {
			t.Fatalf("Get before flush = (%q, %t, %v), want (%q, true, nil)", got, found, err, val)
		}
		flush(t, s)
		if got, found, err := s.Get(key); err != nil || !found || !bytes.Equal(got, val) {
			t.Fatalf("Get after flush = (%q, %t, %v), want (%q, true, nil)", got, found, err, val)
		}
		var seen [][]byte
		if err := s.Scan(key, append(bytes.Clone(key), 0x00), func(k, v []byte) error {
			if !bytes.Equal(k, key) || !bytes.Equal(v, val) {
				t.Fatalf("Scan got (%d B, %q), want (%d B, %q)", len(k), v, len(key), val)
			}
			seen = append(seen, bytes.Clone(k))
			return nil
		}); err != nil {
			t.Fatalf("Scan of %d-byte key failed: %v", len(key), err)
		}
		if len(seen) != 1 {
			t.Fatalf("Scan returned %d keys, want 1", len(seen))
		}
	})
}
