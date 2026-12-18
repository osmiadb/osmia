package kv_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// TestInsertCallsItsFunctionAtTheFlushOfItsBatch writes a batch through a
// Reservation with a function for its durability: the function runs once,
// before the Flush that makes the batch durable returns, and after the
// durable state holds the batch. A Reservation that Release ended writes
// nothing, and the next Write goes on. After Close, ReserveWrite returns
// ErrClosed.
func TestInsertCallsItsFunctionAtTheFlushOfItsBatch(t *testing.T) {
	s, _, _ := openOwned(t, vfs.NewMem(), ownerFixed(), nil)
	r, err := s.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	r.Release()
	r, err = s.ReserveWrite()
	if err != nil {
		t.Fatal(err)
	}
	var b kv.Batch
	b.Set([]byte("a"), []byte("1"))
	b.SetApplied([]byte("first"))
	calls := 0
	var durableAt []byte
	var durableErr error
	if err := r.Insert(&b, func() {
		calls++
		durableAt, durableErr = s.DurableApplied()
	}); err != nil {
		t.Fatal(err)
	}
	r.Release()
	var next kv.Batch
	next.Set([]byte("b"), []byte("1"))
	if err := s.Write(&next); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("the function ran %d times before a flush", calls)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if durableErr != nil {
		t.Fatal(durableErr)
	}
	if calls != 1 || string(durableAt) != "first" {
		t.Errorf("after Flush the function ran %d times with the durable record %q, want once with %q", calls, durableAt, "first")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReserveWrite(); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("ReserveWrite after Close = %v, want ErrClosed", err)
	}
	if err := s.Close(); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("the second Close = %v, want ErrClosed", err)
	}
}
