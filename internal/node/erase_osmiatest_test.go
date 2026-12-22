//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
				if err := n.AdvanceTransitions(t.Context(), clk.Now()); err != nil {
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
