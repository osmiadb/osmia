//go:build osmiatest

package node

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func openOP4ProbeNode(t *testing.T, executor func(testing.TB, Options) Options) (*Node, *queryprocessor.Processor, *clock.Virtual) {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	h, _, codes := testHalter()
	n, err := Open(executor(t, Options{FS: vfs.NewMem(), Dir: "mem", Clock: clk, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := n.Close(t.Context(), false); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return n, p, clk
}

func op4ShardPaused(t *testing.T, sh *shardUnit) bool {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	c, err := catalog.Get(v.Get).ControlState()
	if err != nil {
		t.Fatal(err)
	}
	return c.BackgroundPaused
}

func op4ProbeControl(ctx context.Context, p *queryprocessor.Processor, stmt string) error {
	_, err := p.Control(ctx, stmt, nil, internalcap.MintLoopbackControl())
	return err
}

func op4Settle(t *testing.T, n *Node, clk *clock.Virtual) {
	t.Helper()
	for range 48 {
		synctest.Wait()
		n.o.Executor.RunUntilQuiet()
		if _, err := clk.Advance(30 * time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	synctest.Wait()
	n.o.Executor.RunUntilQuiet()
}

func TestGlobalSyncedBeforeMetaPublish(t *testing.T) {
	for _, race := range []bool{false, true} {
		t.Run(fmt.Sprint(race), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n, p, clk := openOP4ProbeNode(t, manualExecutor)
				mustRun(t, p, tenant.Key{}, "CREATE TABLE g (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp")
				if err := op4ProbeControl(t.Context(), p, "PAUSE BACKGROUND"); err != nil {
					t.Fatal(err)
				}
				mustRun(t, p, tenant.Key{}, "INSERT INTO g (id, exp) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z')")
				synctest.Wait()
				n.o.Executor.RunUntilQuiet()
				if race {
					var once atomic.Bool
					fn := func(sh *shardUnit, _ logentry.LSN) {
						if sh != n.meta || !once.CompareAndSwap(false, true) {
							return
						}
						n.streamUpkeep.WakeTransitions()
						for range 60 {
							n.o.Executor.Step()
							synctest.Wait()
						}
					}
					n.hooks.beforeApply.Store(&fn)
					t.Cleanup(func() { n.hooks.beforeApply.Store(nil) })
				}
				if err := op4ProbeControl(t.Context(), p, "RESUME BACKGROUND"); err != nil {
					t.Fatal(err)
				}
				op4Settle(t, n, clk)
				deleted := tableTTLDeleted(n, "g")
				if deleted != 1 {
					t.Fatalf("24h later: meta paused=%v global paused=%v deleted=%d, want deleted=1",
						op4ShardPaused(t, n.meta), op4ShardPaused(t, n.global), deleted)
				}
			})
		})
	}
}

func TestTenantAfterCancelledResume(t *testing.T) {
	for _, cancelAtMeta := range []bool{false, true} {
		name := "normal"
		if cancelAtMeta {
			name = "cancelled"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n, p, clk := openOP4ProbeNode(t, withExecutor)
				registerTestTenantType(t, n)
				mustRun(t, p, tenant.Key{}, "CREATE TABLE tt (tn tk, id INT64, exp TIMESTAMP, PRIMARY KEY (id)) TENANT KEY (tn) SET ttl = exp")
				if err := op4ProbeControl(t.Context(), p, "PAUSE BACKGROUND"); err != nil {
					t.Fatal(err)
				}
				tn, err := tenant.Parse(testTenantType, "t1", "test tenant")
				if err != nil {
					t.Fatal(err)
				}
				mustRun(t, p, tn, "INSERT INTO tt (id, exp) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z')")
				synctest.Wait()
				n.o.Executor.RunUntilQuiet()
				sh := n.byID[n.router.currentMap().ShardForTenant(testTenantType, "t1")]
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if cancelAtMeta {
					fn := func(s *shardUnit, _ logentry.LSN) {
						if s == n.meta {
							cancel()
						}
					}
					n.hooks.beforeApply.Store(&fn)
					t.Cleanup(func() { n.hooks.beforeApply.Store(nil) })
				}
				resumeErr := op4ProbeControl(ctx, p, "RESUME BACKGROUND")
				if cancelAtMeta && resumeErr == nil {
					t.Fatal("expected cancelled RESUME BACKGROUND to return an error")
				}
				if !cancelAtMeta && resumeErr != nil {
					t.Fatalf("RESUME BACKGROUND: %v", resumeErr)
				}
				op4Settle(t, n, clk)
				deleted := tableTTLDeleted(n, "tt")
				if op4ShardPaused(t, sh) {
					t.Fatalf("24h later: shard=%s still paused (meta paused=%v global paused=%v deleted=%d)",
						sh.id, op4ShardPaused(t, n.meta), op4ShardPaused(t, n.global), deleted)
				}
				if deleted != 1 {
					t.Fatalf("24h later: shard=%s meta paused=%v shard paused=%v global paused=%v deleted=%d, want deleted=1",
						sh.id, op4ShardPaused(t, n.meta), op4ShardPaused(t, sh), op4ShardPaused(t, n.global), deleted)
				}
			})
		})
	}
}

func tableTTLDeleted(n *Node, tbl string) uint64 {
	var deleted uint64
	for _, m := range n.tableTTL.Metrics() {
		if m.TableName == tbl {
			deleted += m.DeletedRows
		}
	}
	return deleted
}
