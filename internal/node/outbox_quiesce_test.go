package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
)

// The commit of a PURGE TENANT or of a FENCE TENANT first waits for the
// sends in flight of its tenant, as a sender and as a receiver, holds the
// sends of the tenant until the commit ends, and invalidates the groups
// that the sender read when it commits, or when its result is unknown.
// Another commit stops no send.
func TestPurgeAndFenceStopTheSendsOfTheirTenant(t *testing.T) {
	id, _ := gateCustomer.ID()
	purge := commitrequest.Request{StreamOps: []commitrequest.StreamOp{commitrequest.TenantPurge{TenantTypeID: gateCustomer.TypeID(), Tenant: id}}}
	fence := commitrequest.Request{Tenant: gateCustomer, FenceTransition: commitrequest.FenceTransition{Fence: commitrequest.FencePlain}}
	plain := commitrequest.Request{Tenant: gateCustomer}
	committed := commitrequest.Answer{Kind: commitrequest.Committed}
	for name, req := range map[string]commitrequest.Request{"PURGE TENANT": purge, "FENCE TENANT": fence} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := &Node{outboxGate: newOutboxSendGate(nil)}
				end, ok := n.outboxGate.begin(outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1})
				if !ok {
					t.Fatal("a send before the commit did not start")
				}
				released := make(chan func())
				go func() {
					release, err := n.quiesceOutbox(t.Context(), req)
					if err != nil {
						t.Error(err)
					}
					released <- release
				}()
				synctest.Wait()
				select {
				case <-released:
					t.Fatal("the commit did not wait for the send in flight")
				default:
				}
				end()
				release := <-released
				for _, g := range []outboxkey.OutboxGroup{{Src: gateCustomer, Dst: gateShop, Target: 1}, {Src: gateShop, Dst: gateCustomer, Target: 1}} {
					if _, ok := n.outboxGate.begin(g); ok {
						t.Errorf("a send of the group %+v started during the commit", g)
					}
				}
				gen := n.outboxGate.generation()
				n.invalidateOutbox(req, commitrequest.Answer{Kind: commitrequest.Aborted}, nil)
				n.invalidateOutbox(req, committed, errors.New("no entry"))
				if n.outboxGate.generation() != gen {
					t.Error("a commit that did not commit invalidated the groups")
				}
				n.invalidateOutbox(req, commitrequest.Answer{Kind: commitrequest.Unknown, Err: context.DeadlineExceeded}, nil)
				if n.outboxGate.generation() == gen {
					t.Error("a commit whose result is unknown did not invalidate the groups")
				}
				gen = n.outboxGate.generation()
				n.invalidateOutbox(req, committed, nil)
				if n.outboxGate.generation() == gen {
					t.Error("the commit did not invalidate the groups")
				}
				release()
				end, ok = n.outboxGate.begin(outboxkey.OutboxGroup{Src: gateCustomer, Dst: gateShop, Target: 1})
				if !ok {
					t.Fatal("a send after the commit did not start")
				}
				end()
			})
		})
	}
	n := &Node{outboxGate: newOutboxSendGate(nil)}
	end, _ := n.outboxGate.begin(outboxkey.OutboxGroup{Src: gateCustomer, Dst: gateShop, Target: 1})
	defer end()
	release, err := n.quiesceOutbox(t.Context(), plain)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	gen := n.outboxGate.generation()
	n.invalidateOutbox(plain, committed, nil)
	if _, ok := n.outboxGate.begin(outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1}); !ok || n.outboxGate.generation() != gen {
		t.Error("a commit of no PURGE TENANT and no FENCE TENANT stopped a send or invalidated the groups")
	}
}
