//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// While the clock fault drop_sync_hold is on, the retirement pass skips
// syncing dropped Streams, Queues, Consumers, and Schedules from Meta to Data
// Shards, leaving the StreamRoot and keys on the Data Shard at the older
// catalog version. Once the fault is off, the next retirement pass catches
// the Data Shard up to Meta's catalog version and removes the StreamRoot and
// keys.
func TestTheRetirementPassSkipsSyncDropsWhileDropSyncHoldIsOn(t *testing.T) {
	testport.SetFault(testport.Clock, testport.DropSyncHold, true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, testport.DropSyncHold, false) })
	synctest.Test(t, func(t *testing.T) {
		_, hooked := hookedClock()
		n, ex := steppedNode(t, hooked)
		sh := n.global
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		emitEvents(t, n, def.ID, *def, "", 1)
		boundedQuiet(t, ex)

		preDropCatVer := sh.catalogVersion()
		mv, err := n.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		mlsn, mcat := mv.LSN(), mv.CatalogVersion()
		if err := mv.Close(); err != nil {
			t.Fatal(err)
		}
		dropMuts := []logentry.Mutation{
			logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "jobs")},
			logentry.TableDelete{Key: catalog.DescriptorKey(def.ID)},
		}
		ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           mlsn,
			Mutations:          dropMuts,
			BaseCatalogVersion: ids.CatalogVersion(mcat),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("commit DROP STREAM on Meta = (%+v, %v)", ans, err)
		}
		n.metaAdj.Release(ans.Ticket)
		if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
			t.Fatal(err)
		}
		metaCatVer := n.meta.catalogVersion()
		if metaCatVer <= preDropCatVer {
			t.Fatalf("Meta catalog version %d did not advance past %d after DROP STREAM", metaCatVer, preDropCatVer)
		}

		inspect := func() (hasRoot bool, eventKeys, metaKeys int) {
			t.Helper()
			v, err := sh.machine.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cerr := v.Close(); cerr != nil {
					t.Error(cerr)
				}
			}()
			_, hasRoot, err = v.StreamRoot(logentry.StreamID(def.ID))
			if err != nil {
				t.Fatal(err)
			}
			count := func(span keyspace.Span) int {
				n := 0
				if err := v.Scan(span.Start, span.End, func(_, _ []byte) error {
					n++
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return n
			}
			return hasRoot, count(streamkey.StreamEventGroupSpan(def.ID)), count(streamkey.StreamMetaGroupSpan(def.ID))
		}

		boundedQuiet(t, ex)
		if got := sh.catalogVersion(); got != preDropCatVer {
			t.Fatalf("while drop_sync_hold is on, shard %q catalog version = %d, want %d (Meta %d)", sh.id, got, preDropCatVer, metaCatVer)
		}
		if hasRoot, eventKeys, metaKeys := inspect(); !hasRoot || eventKeys == 0 || metaKeys == 0 {
			t.Fatalf("while drop_sync_hold is on, shard %q has root=%t eventKeys=%d metaKeys=%d, want root=true and non-empty keys", sh.id, hasRoot, eventKeys, metaKeys)
		}

		testport.SetFault(testport.Clock, testport.DropSyncHold, false)
		n.streamUpkeep.WakeRetirement()
		boundedQuiet(t, ex)
		if got := sh.catalogVersion(); got != metaCatVer {
			t.Fatalf("after drop_sync_hold is off, shard %q catalog version = %d, want Meta %d", sh.id, got, metaCatVer)
		}
		if hasRoot, eventKeys, metaKeys := inspect(); hasRoot || eventKeys != 0 || metaKeys != 0 {
			t.Fatalf("after drop_sync_hold is off, shard %q has root=%t eventKeys=%d metaKeys=%d, want root=false and 0 keys", sh.id, hasRoot, eventKeys, metaKeys)
		}
	})
}
