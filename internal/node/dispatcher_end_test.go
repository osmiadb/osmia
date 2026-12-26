package node

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// catalogObserver calls itself for each version of the catalog that Meta
// applied.
type catalogObserver func()

func (o catalogObserver) OnCatalogApplied(authz.Snapshot, ids.CatalogVersion, time.Time) { o() }

// Meta applies its entries while a dispatcher that an entry of Meta ended
// still runs a step, and that step waits for the token of serial of the
// Global Shard, which a run alone holds. The run alone can check a credential
// then: the check waits until Meta applied its last entry.
//
// The step reaches that wait with no hook. A dispatcher makes the due events
// of its queue visible in entries of at most commitrequest.MaxPromotedEvents
// events, and gives back the token between them. When Meta ends its context
// while it waits for the token and holds no drop fence, it returns without
// taking the token again, so the step ends before the run alone ends.
func TestMetaAppliesWhileTheLastStepOfADispatcherWaitsForARunAlone(t *testing.T) {
	for _, c := range []struct {
		name string
		// sql is the change of the catalog that ends the dispatcher. evicts is
		// true when an observer of the catalog ends it, as the check of the
		// credentials of a session does.
		sql    string
		evicts bool
		want   reasons.Error
	}{
		{name: "the drop of the queue", sql: "DROP QUEUE q", want: reasons.ObjectNotFound},
		{name: "the end of the credential of the stream", sql: "CREATE ROLE other", evicts: true, want: reasons.PermissionDenied},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vc := clock.NewVirtual(clock.Real{})
				vc.Freeze()
				const dispatcher = "dispatcher of the consumer public.q"
				ex := background.New(background.Options{Clock: vc, Stepped: true, Pick: func(ready []string) int {
					return max(0, slices.Index(ready, dispatcher))
				}})
				t.Cleanup(func() {
					if err := ex.Close(); err != nil {
						t.Error(err)
					}
				})
				n := leadNode(t, Options{InMemory: true, Clock: vc, Executor: ex})
				mustSQL(t, n, "CREATE QUEUE q (id INT64)")
				rows := make([]string, commitrequest.MaxPromotedEvents+1)
				for i := range rows {
					rows[i] = fmt.Sprintf("(%d)", i)
				}
				if err := execOn(t.Context(), n.leader, tenant.Key{}, "EMIT INTO q (id) VALUES "+strings.Join(rows, ", ")+" VISIBLE AT NOW() + INTERVAL '10 seconds'"); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				w, err := n.Delivery().Subscribe(t.Context(), "q", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				ex.RunUntilQuiet()
				if _, err := vc.Advance(15 * time.Second); err != nil {
					t.Fatal(err)
				}

				// Let one try of the step run at a time, until it made the first
				// events visible: another run alone waits behind each try.
				adj := n.global.currentAdj()
				alone, err := adj.Alone(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { alone.End() }()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				appended := adj.AppendedLSN()
				step := make(chan struct{})
				go func() {
					defer close(step)
					ex.Step()
				}()
				synctest.Wait()
				for adj.AppendedLSN() == appended && !isClosed(step) {
					next := make(chan *adjudicator.Alone)
					go func() {
						a, err := adj.Alone(context.Background())
						if err != nil {
							t.Error(err)
						}
						next <- a
					}()
					synctest.Wait()
					alone.End()
					alone = <-next
					synctest.Wait()
				}
				if isClosed(step) {
					t.Fatal("the step of the dispatcher did not wait for the run alone after it made events visible")
				}

				if c.evicts {
					n.RegisterCatalogObserver(catalogObserver(func() { w.Fail(dberr.New(reasons.PermissionDenied, "the credential ended")) }))
				}
				changed := make(chan error, 1)
				go func() { changed <- ddlOn(context.Background(), n.leader, c.sql) }()
				synctest.Wait()
				if len(changed) == 0 {
					t.Errorf("%s waits for the step of the dispatcher that it ended", c.sql)
				}
				// Another request writes Meta, as the flush of the statistics does.
				at, err := n.meta.machine.Views().Applied()
				if err != nil {
					t.Fatal(err)
				}
				key := []byte("another request")
				ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
					Snapshot:           at,
					Writes:             []commitrequest.Range{commitrequest.Point(key)},
					Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("v")}},
					BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
					DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
				})
				if err != nil || ans.Kind != commitrequest.Committed {
					t.Fatalf("write Meta = %+v, %v", ans, err)
				}
				n.metaAdj.Release(ans.Ticket)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				if _, err := n.router.MetaCatalogVersion(ctx); err != nil {
					t.Errorf("the check of a credential in the run alone: %v; Meta did not apply its last entry", err)
				}
				synctest.Wait()
				if !isClosed(step) {
					t.Error("the step of the dispatcher waited for the run alone after Meta ended it")
				}
				alone.End()
				if err := <-changed; err != nil {
					t.Error(err)
				}
				<-step
				if _, err := w.Next(t.Context()); reasonOf(err) != c.want {
					t.Errorf("Next of the worker = %v, want %s", err, c.want.Reason())
				}
			})
		})
	}
}
