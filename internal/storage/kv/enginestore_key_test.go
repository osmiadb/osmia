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
