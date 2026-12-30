//go:build osmiatest

package node

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestDropConsumerTriggersScatteredRetirementBothPaths(t *testing.T) {
	for _, mode := range []string{"delta", "diff"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				n := streamNode(t, clk, nil)
				def := tenantStream()
				def.MaxAge = opt.Some(ids.DurationMicrosOf(time.Second))
				def.ID = createStream(t, n, "jobs", *def)
				c := consumerDef()
				c.Start = catalog.StartEarliest{}
				cid := createConsumer(t, n, "w", def, "jobs", c)
				a, _ := sameShardTenants(t)
				sh := shardOf(n, a)

				// Emit pos 0, deliver it, and TERM it so consumer w holds pos 0 in HeldByDLQ.
				emitCanaryEvent(t, sh, def.ID, *def, a, 1, []byte("pos0"))
				d := deliverOn(t, n, sh, def.ID, uint64(cid), 1)
				if len(d) != 1 {
					t.Fatalf("delivered %d events, want 1", len(d))
				}
				settleOn(t, n, sh, def.ID, uint64(cid), d[0].Receipt, commitrequest.SettleTerm, 0)

				// Advance past max_age and emit pos 1 so pos 0 expires from the
				// stream while staying pinned solely by consumer w's DLQ hold.
				if _, err := clk.Advance(2 * time.Second); err != nil {
					t.Fatal(err)
				}
				emitCanaryEvent(t, sh, def.ID, *def, a, 2, []byte("pos1"))
				if err := n.AdvanceTransitions(t.Context(), clk.WallNow().Time()); err != nil {
					t.Fatalf("AdvanceTransitions: %v", err)
				}
				before := readStream(t, sh, def.ID)
				if fmtLive := before.live; len(fmtLive) != 2 || fmtLive[0] != 0 || fmtLive[1] != 1 {
					t.Fatalf("before DROP CONSUMER live positions = %v, want [0 1]", fmtLive)
				}

				// Prepare DROP CONSUMER catalog mutations.
				updated := def.Clone()
				updated.Consumers = nil
				sdesc, err := catalog.EncodeDescriptor(updated)
				if err != nil {
					t.Fatal(err)
				}
				dropMuts := []logentry.Mutation{
					logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "w")},
					logentry.TableDelete{Key: catalog.DescriptorKey(cid)},
					logentry.TablePut{Key: catalog.DescriptorKey(def.ID), Value: sdesc},
				}
				if mode == "delta" {
					changeCatalog(t, n, dropMuts, nil)
				} else {
					oldVer := sh.catalogVersion()
					mv, err := n.meta.machine.Views().View()
					if err != nil {
						t.Fatal(err)
					}
					mlsn, mcat := mv.LSN(), mv.CatalogVersion()
					if err := mv.Close(); err != nil {
						t.Fatal(err)
					}
					ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
						Snapshot:           mlsn,
						Mutations:          dropMuts,
						BaseCatalogVersion: ids.CatalogVersion(mcat),
						CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
						DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
					})
					if err != nil || ans.Kind != commitrequest.Committed {
						t.Fatalf("commit DROP CONSUMER on Meta = (%+v, %v)", ans, err)
					}
					n.metaAdj.Release(ans.Ticket)
					if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
						t.Fatal(err)
					}
					n.syncer.DropDeltas(oldVer)
					if err := n.syncer.SyncFromDiff(t.Context(), sh.id); err != nil {
						t.Fatalf("SyncFromDiff: %v", err)
					}
					n.o.Executor.RunUntilQuiet()
				}

				after := readStream(t, sh, def.ID)
				if len(after.live) != 1 || after.live[0] != 1 {
					t.Fatalf("%s path: after DROP CONSUMER live positions = %v, want [1]", mode, after.live)
				}
				v, err := sh.machine.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = v.Close() }()
				if _, found, err := v.Get(streamkey.StreamDiffPendingKey(def.ID)); err != nil || found {
					t.Fatalf("%s path: diff_pending after drain = (found=%t, err=%v), want absent", mode, found, err)
				}
			})
		})
	}
}

func TestRetireScatteredRealTruncateOCCConflictPreservesNeedsPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, nil)
		def := tenantStream()
		sid := createStream(t, n, "big", *def)
		def.ID = sid
		a, b := sameShardTenants(t)
		sh := shardOf(n, a)
		limits := consumerupkeep.AdjudicatorLimits(def.Limits())
		payloadA := logentry.NewEventBytes(eventPayload(t, def.Schema, a, []byte("a")))
		payloadB := logentry.NewEventBytes(eventPayload(t, def.Schema, b, []byte("b")))

		const scatteredWindow = 1 << 16
		const batchSize = 2000
		var seq uint64
		emitOp := func(tenant string, payload logentry.EventBytes) commitrequest.StreamOp {
			seq++
			var eid [16]byte
			eid[0] = 0x77
			eid[8] = byte(seq >> 56)
			eid[9] = byte(seq >> 48)
			eid[10] = byte(seq >> 40)
			eid[11] = byte(seq >> 32)
			eid[12] = byte(seq >> 24)
			eid[13] = byte(seq >> 16)
			eid[14] = byte(seq >> 8)
			eid[15] = byte(seq)
			return commitrequest.StreamEmit{
				Stream: logentry.StreamID(sid),
				Limits: limits,
				Event:  logentry.StreamEvent{EventID: eid, HasTenant: true, TenantTypeID: testTenantType, Tenant: tenant, Payload: payload},
			}
		}

		// Tenant b holds pos 0 (in window 0) and pos scatteredWindow+1 (in the
		// final window); tenant a fills positions 1..scatteredWindow.
		commitOn(t, sh, commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			StreamOps:          []commitrequest.StreamOp{emitOp(b, payloadB)},
		})
		for remaining := scatteredWindow; remaining > 0; {
			k := min(remaining, batchSize)
			ops := make([]commitrequest.StreamOp, k)
			for i := range k {
				ops[i] = emitOp(a, payloadA)
			}
			commitOn(t, sh, commitrequest.Request{
				Snapshot:           sh.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				StreamOps:          ops,
			})
			remaining -= k
		}
		commitOn(t, sh, commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			StreamOps:          []commitrequest.StreamOp{emitOp(b, payloadB)},
		})

		dpKey := streamkey.StreamDiffPendingKey(sid)
		var hooked atomic.Bool
		streamupkeep.SetScatteredCommitHook(func(shardID ids.ShardID, req *commitrequest.Request) {
			if shardID != sh.id {
				return
			}
			isFinalDelete := false
			for _, mut := range req.Mutations {
				if del, ok := mut.(logentry.TableDelete); ok && string(del.Key) == string(dpKey) {
					isFinalDelete = true
					break
				}
			}
			if !isFinalDelete || !hooked.CompareAndSwap(false, true) {
				return
			}
			// Interleave a real TRUNCATE for tenant b between streamupkeep's
			// View scan of the final window and shardcommit submission.
			commitOn(t, sh, commitrequest.Request{
				Snapshot:           sh.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
				StreamOps: []commitrequest.StreamOp{
					commitrequest.StreamTruncate{Stream: logentry.StreamID(sid), Tenant: keyspace.ForTenant(testTenantType, b)},
				},
			})
		})
		t.Cleanup(func() { streamupkeep.SetScatteredCommitHook(nil) })

		// Trigger first TRUNCATE for tenant a and wake retirement; the final
		// window aborts on OCC conflict with tenant b's TRUNCATE and retries.
		commitOn(t, sh, commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			StreamOps: []commitrequest.StreamOp{
				commitrequest.StreamTruncate{Stream: logentry.StreamID(sid), Tenant: keyspace.ForTenant(testTenantType, a)},
			},
		})
		n.streamUpkeep.WakeRetirement()
		n.o.Executor.RunUntilQuiet()
		if !hooked.Load() {
			t.Fatal("scattered commit hook did not fire on the final window delete")
		}
		if _, err := clk.Advance(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		after := readStream(t, sh, sid)
		if len(after.live) != 0 {
			t.Fatalf("after real OCC TRUNCATE conflict + retry, live positions = %v, want empty", after.live)
		}
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		if _, found, err := v.Get(dpKey); err != nil || found {
			t.Fatalf("diff_pending after drain = (found=%t, err=%v), want absent", found, err)
		}
	})
}
