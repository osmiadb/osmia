package kv_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// TestWriteCallsOnDurableAtTheFlushOfItsBatch writes a batch with an onDurable
// function: the function runs once, before the Flush that makes the batch
// durable returns, and after the durable state holds the batch. After Close,
// Write returns ErrClosed.
func TestWriteCallsOnDurableAtTheFlushOfItsBatch(t *testing.T) {
	s, _, _ := openOwned(t, vfs.NewMem(), ownerFixed(), nil)
	var b kv.Batch
	b.Set([]byte("a"), []byte("1"))
	b.SetApplied([]byte("first"))
	calls := 0
	var durableAt []byte
	var durableErr error
	b.SetOnDurable(func() {
		calls++
		durableAt, durableErr = s.DurableApplied()
	})
	if err := s.Write(&b); err != nil {
		t.Fatal(err)
	}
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
	if err := s.Write(&next); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("Write after Close = %v, want ErrClosed", err)
	}
	if err := s.Close(); !errors.Is(err, kv.ErrClosed) {
		t.Errorf("the second Close = %v, want ErrClosed", err)
	}
}

// TestWriteOfABatchWithOnlyAFunctionCallsItAtTheFlush writes a batch with no
// operation and no applied record, only an onDurable function: the function
// runs once, at the Flush and not before.
func TestWriteOfABatchWithOnlyAFunctionCallsItAtTheFlush(t *testing.T) {
	s, _, _ := openOwned(t, vfs.NewMem(), ownerFixed(), nil)
	var b kv.Batch
	calls := 0
	b.SetOnDurable(func() { calls++ })
	if err := s.Write(&b); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("the function ran %d times before a flush", calls)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("after Flush the function ran %d times, want once", calls)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("after Close the function ran %d times, want once", calls)
	}
}
