package outbox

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
// sends of the tenant until the commit ends, and invalidates the groups that
// the sender read when it commits, or when its result is unknown. Another
// commit stops no send.
func TestPurgeAndFenceStopTheSendsOfTheirTenant(t *testing.T) {
	id, _ := gateCustomer.ID()
	purge := commitrequest.Request{StreamOps: []commitrequest.StreamOp{commitrequest.TenantPurge{TenantTypeID: gateCustomer.TypeID(), Tenant: id}}}
	fence := commitrequest.Request{Tenant: gateCustomer, FenceTransition: commitrequest.FenceTransition{Fence: commitrequest.FencePlain}}
	plain := commitrequest.Request{Tenant: gateCustomer}
	committed := commitrequest.Answer{Kind: commitrequest.Committed}
	for name, req := range map[string]commitrequest.Request{"PURGE TENANT": purge, "FENCE TENANT": fence} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gt := NewSendGate(nil)
				end, ok := gt.Begin(outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1})
				if !ok {
					t.Fatal("a send before the commit did not start")
				}
				released := make(chan func())
				go func() {
					release, err := gt.Quiesce(t.Context(), req)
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
					if _, ok := gt.Begin(g); ok {
						t.Errorf("a send of the group %+v started during the commit", g)
					}
				}
				gen := gt.Generation()
				gt.InvalidateCommit(req, commitrequest.Answer{Kind: commitrequest.Aborted}, nil)
				gt.InvalidateCommit(req, committed, errors.New("no entry"))
				if gt.Generation() != gen {
					t.Error("a commit that did not commit invalidated the groups")
				}
				gt.InvalidateCommit(req, commitrequest.Answer{Kind: commitrequest.Unknown, Err: context.DeadlineExceeded}, nil)
				if gt.Generation() == gen {
					t.Error("a commit whose result is unknown did not invalidate the groups")
				}
				gen = gt.Generation()
				gt.InvalidateCommit(req, committed, nil)
				if gt.Generation() == gen {
					t.Error("the commit did not invalidate the groups")
				}
				release()
				end, ok = gt.Begin(outboxkey.OutboxGroup{Src: gateCustomer, Dst: gateShop, Target: 1})
				if !ok {
					t.Fatal("a send after the commit did not start")
				}
				end()
			})
		})
	}
	gt := NewSendGate(nil)
	end, _ := gt.Begin(outboxkey.OutboxGroup{Src: gateCustomer, Dst: gateShop, Target: 1})
	defer end()
	release, err := gt.Quiesce(t.Context(), plain)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	gen := gt.Generation()
	gt.InvalidateCommit(plain, committed, nil)
	if _, ok := gt.Begin(outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1}); !ok || gt.Generation() != gen {
		t.Error("a commit of no PURGE TENANT and no FENCE TENANT stopped a send or invalidated the groups")
	}
}
