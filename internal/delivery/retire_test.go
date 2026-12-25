package delivery

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// heldStep is a service whose dispatcher of the consumer public.c holds its
// first step in the commit of a ConsumerDeliver, which ignores the end of its
// context as the end of a try does that waits for the token of an
// Adjudicator. The commit then returns the event at the position 1, and each
// later commit the event at the position 2, once.
type heldStep struct {
	ex  *background.Executor
	svc *Service
	w   *Worker
	// ctx is the context of the held step, which release ends.
	ctx     context.Context
	release chan struct{}
}

func holdStep(t *testing.T) *heldStep {
	t.Helper()
	fs := newFakeShards(t)
	fs.events[fakeStreamID] = map[uint64][]byte{
		1: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("one"), false),
		2: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("two"), false),
	}
	h := &heldStep{ex: background.New(background.Options{Clock: clock.Real{}}), release: make(chan struct{})}
	entered := make(chan struct{})
	tries := 0
	fs.commitFn = func(ctx context.Context, shardID ids.ShardID, _ commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
		if shardID != fakeGlobalShard {
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		fs.mu.Lock()
		tries++
		try := tries
		fs.mu.Unlock()
		if try > 2 {
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		if try == 1 {
			h.ctx = ctx
			close(entered)
			<-h.release
		}
		return commitrequest.Answer{
			Kind:       commitrequest.Committed,
			LSN:        1,
			Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: uint64(try), Seq: ids.StreamSeq(try), Receipt: "r", EventID: [16]byte{byte(try)}}},
		}, nil
	}
	h.svc = New(Config{Shards: fs, Executor: h.ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
	h.w = h.subscribe(t)
	<-entered
	return h
}

// subscribe returns a worker of the consumer public.c with one credit.
func (h *heldStep) subscribe(t *testing.T) *Worker {
	t.Helper()
	w, err := h.svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AddCredits(1); err != nil {
		t.Fatal(err)
	}
	return w
}

// returned reports whether c is closed, without waiting.
func returned(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// What ends a subscription does not wait for the step of its dispatcher in
// flight, and ends the context of that step. The next worker of the same
// consumer gets a new dispatcher, whose steps overlap the held one. What the
// held step took then goes to no worker.
func TestTheEndOfASubscriptionDoesNotWaitForItsDispatcher(t *testing.T) {
	revoked := dberr.New(reasons.PermissionDenied, "revoked")
	lost := dberr.New(reasons.LeaderUnavailable, "the term ended")
	for _, c := range []struct {
		name string
		end  func(h *heldStep) error
		want reasons.Error
	}{
		{"DetachInvalid", func(h *heldStep) error {
			return h.svc.DetachInvalid(func(ids.ObjectID, catalog.ObjectKind, string, string) (bool, error) { return false, nil })
		}, reasons.ObjectNotFound},
		{"Worker.Fail", func(h *heldStep) error { h.w.Fail(revoked); return nil }, reasons.PermissionDenied},
		{"DetachShard", func(h *heldStep) error { h.svc.DetachShard(fakeMetaShard, lost); return nil }, reasons.LeaderUnavailable},
		{"Worker.Close", func(h *heldStep) error { h.w.Close(); return nil }, reasons.LeaderUnavailable},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := holdStep(t)
				release := sync.OnceFunc(func() { close(h.release) })
				defer release()
				ended := make(chan struct{})
				go func() {
					defer close(ended)
					if err := c.end(h); err != nil {
						t.Error(err)
					}
				}()
				synctest.Wait()
				if !returned(ended) {
					t.Fatal("it waits for the step of the dispatcher in flight")
				}
				if h.ctx.Err() == nil {
					t.Error("the context of the step in flight did not end")
				}
				next := h.subscribe(t)
				synctest.Wait()
				if got := next.Queued(); got != 1 {
					t.Errorf("the new worker has %d events while the held step runs, want 1", got)
				}
				if err := next.AddCredits(1); err != nil {
					t.Error(err)
				}
				release()
				synctest.Wait()
				if got := h.w.Queued(); got != 0 {
					t.Errorf("the ended worker has %d events, want 0", got)
				}
				if _, err := h.w.Next(t.Context()); reasonOf(err) != c.want {
					t.Errorf("Next of the ended worker = %v, want %s", err, c.want.Reason())
				}
				if got := next.Queued(); got != 1 {
					t.Errorf("the new worker has %d events after the held step, want 1", got)
				}
				if d, err := next.Next(t.Context()); err != nil || d.Seq != 2 {
					t.Errorf("the new worker got the event %d, %v, want the event 2", d.Seq, err)
				}
				if err := errors.Join(h.svc.Stop(), h.ex.Close()); err != nil {
					t.Error(err)
				}
			})
		})
	}
}

// Stop returns after the last step of a dispatcher that a worker retired
// before it.
func TestStopWaitsForTheLastStepOfARetiredDispatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := holdStep(t)
		release := sync.OnceFunc(func() { close(h.release) })
		defer release()
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			h.w.Close()
		}()
		synctest.Wait()
		var err error
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			err = h.svc.Stop()
		}()
		synctest.Wait()
		if returned(stopped) {
			t.Error("Stop returned while the last step of the dispatcher runs")
		}
		release()
		<-ended
		<-stopped
		if err := errors.Join(err, h.ex.Close()); err != nil {
			t.Error(err)
		}
	})
}
