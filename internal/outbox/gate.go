package outbox

import (
	"context"
	"sync"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
)

// SendGate orders the sends of the events of EMIT ASYNC INTO of a node with
// the operations that must see no send of some events in flight: the discard
// of the events of a sender (DROP OUTBOX FROM, PURGE TENANT of the sender)
// stops the sends of the sender, and the discard of the events for a receiver
// (DROP OUTBOX TO, PURGE TENANT of the receiver) stops the sends to the
// receiver. Each send of a group of events runs between Begin and the end
// that Begin returns, and a stop waits until the sends that it stops have
// ended.
//
// A sender or a receiver is a keyspace.Tenant: NoTenant is the Global Shard
// as a sender, and the global Streams and Queues as a receiver. Several stops
// of one sender or one receiver can hold it at one time; its sends start
// again when the last of them is released, and the gate then calls its
// function released, so that the sender tries the groups that the stop held.
//
// The groups that a sender keeps in memory to send follow the outbox of the
// shard. An operation that removes events of the outbox without a send calls
// Invalidate, and the sender reads its groups again when the generation that
// it read them at is no longer the current one.
//
// The gate also refuses a send of a group whose send is in flight, so that no
// two sends of one group overlap, and the end of the send in flight then
// calls released.
//
// A SendGate is safe for concurrent use.
type SendGate struct {
	mu sync.Mutex
	// stopped holds the number of the stops that hold each sender and each
	// receiver.
	stopped map[gateParty]int
	// sending holds the number of the sends in flight of each sender and to
	// each receiver.
	sending map[gateParty]int
	// idle holds, for each sender and receiver that a stop waits for, the
	// channel that closes when it has no send in flight.
	idle map[gateParty]chan struct{}
	// inFlight holds each group with a send in flight, and true when Begin
	// refused another send of it.
	inFlight map[outboxkey.OutboxGroup]bool
	gen      uint64
	// released, when it is not nil, is called without mu after the last stop
	// of a sender or a receiver is released.
	released func()
}

// gateParty is a sender (src) or a receiver of the sends of a SendGate.
type gateParty struct {
	tenant keyspace.Tenant
	src    bool
}

// NewSendGate returns a gate that calls released, when it is not nil, after
// the last stop of a sender or a receiver is released.
func NewSendGate(released func()) *SendGate {
	return &SendGate{
		stopped:  map[gateParty]int{},
		sending:  map[gateParty]int{},
		idle:     map[gateParty]chan struct{}{},
		inFlight: map[outboxkey.OutboxGroup]bool{},
		released: released,
	}
}

// Begin starts a send of the events of the group g. ok is false when a stop
// holds the sender or the receiver of g, or a send of g is in flight: the
// send does not start, and the caller sends another group. Otherwise the
// caller calls end once when the send has ended, whether it stored the
// events or not.
func (gt *SendGate) Begin(g outboxkey.OutboxGroup) (end func(), ok bool) {
	src, dst := gateParty{tenant: g.Src, src: true}, gateParty{tenant: g.Dst}
	gt.mu.Lock()
	defer gt.mu.Unlock()
	if gt.stopped[src] > 0 || gt.stopped[dst] > 0 {
		return nil, false
	}
	if _, busy := gt.inFlight[g]; busy {
		gt.inFlight[g] = true
		return nil, false
	}
	gt.inFlight[g] = false
	gt.sending[src]++
	gt.sending[dst]++
	return sync.OnceFunc(func() {
		gt.mu.Lock()
		gt.done(src)
		gt.done(dst)
		refused := gt.inFlight[g]
		delete(gt.inFlight, g)
		gt.mu.Unlock()
		if refused && gt.released != nil {
			gt.released()
		}
	}), true
}

// done ends one send of p. The caller holds mu.
func (gt *SendGate) done(p gateParty) {
	gt.sending[p]--
	if gt.sending[p] > 0 {
		return
	}
	delete(gt.sending, p)
	if ch, ok := gt.idle[p]; ok {
		close(ch)
		delete(gt.idle, p)
	}
}

// StopSource stops the sends of the sender src, and waits until its sends in
// flight have ended. The caller calls release once to let them start again;
// the release of the last stop of src calls released. When ctx ends first,
// StopSource stops nothing and returns the error of ctx.
func (gt *SendGate) StopSource(ctx context.Context, src keyspace.Tenant) (release func(), err error) {
	return gt.stop(ctx, gateParty{tenant: src, src: true})
}

// StopDest stops the sends to the receiver dst, as StopSource stops the sends
// of a sender.
func (gt *SendGate) StopDest(ctx context.Context, dst keyspace.Tenant) (release func(), err error) {
	return gt.stop(ctx, gateParty{tenant: dst})
}

// stop stops the sends of p, and waits until its sends in flight have ended.
func (gt *SendGate) stop(ctx context.Context, p gateParty) (func(), error) {
	gt.mu.Lock()
	gt.stopped[p]++
	var wait chan struct{}
	if gt.sending[p] > 0 {
		wait = gt.idle[p]
		if wait == nil {
			wait = make(chan struct{})
			gt.idle[p] = wait
		}
	}
	gt.mu.Unlock()
	release := sync.OnceFunc(func() {
		gt.mu.Lock()
		gt.stopped[p]--
		last := gt.stopped[p] == 0
		if last {
			delete(gt.stopped, p)
		}
		gt.mu.Unlock()
		if last && gt.released != nil {
			gt.released()
		}
	})
	if wait == nil {
		return release, nil
	}
	select {
	case <-wait:
		return release, nil
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
}

// Invalidate tells the sender that the outbox lost events without a send, so
// that the groups that it read before are no longer current.
func (gt *SendGate) Invalidate() {
	gt.mu.Lock()
	defer gt.mu.Unlock()
	gt.gen++
}

// Generation returns the current generation of the groups: a sender that read
// its groups at an earlier generation reads them again.
func (gt *SendGate) Generation() uint64 {
	gt.mu.Lock()
	defer gt.mu.Unlock()
	return gt.gen
}
