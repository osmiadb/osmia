package node

import (
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type mutableNodeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *mutableNodeClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *mutableNodeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func (c *mutableNodeClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }

// While the OS clock stands still, commits on two distinct shards share the
// node's term clock and therefore receive strictly increasing stamps, each
// recorded in its shard's WAL entry.
func TestCommitsOnTwoShardsWithStandingClockHaveStrictlyGrowingStamps(t *testing.T) {
	h, _, codes := testHalter()
	vclock := fixedNodeClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: vclock, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(t.Context(), true); err != nil {
			t.Errorf("close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_stamp AS STRING"},
	}, nil, nil); err != nil {
		t.Fatalf("create tenant type: %v", err)
	}
	ta, err := lead.ResolveTenant(t.Context(), "tk_stamp", "tenant-a", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("resolve tenant-a: %v", err)
	}
	tidA, _ := ta.Get()
	shA := n.byID[shardmap.Default().ShardForTenant(ta.TypeID(), tidA)]
	shB := n.byID[shardmap.GlobalID]
	if shA.id == shB.id {
		t.Fatalf("expected two distinct shards, both are %s", shA.id)
	}

	commitKey := func(sh *shardUnit, key string) ids.Stamp {
		t.Helper()
		rawKey := []byte(key)
		ans, err := sh.currentAdj().Commit(t.Context(), commitrequest.Request{
			Snapshot:           sh.log.CommittedLSN(),
			Writes:             []commitrequest.Range{commitrequest.Point(rawKey)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: rawKey, Value: []byte("v")}},
			BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("commit on %s = (%+v, %v)", sh.id, ans, err)
		}
		sh.currentAdj().Release(ans.Ticket)
		if err := n.waitShardApplied(t.Context(), sh); err != nil {
			t.Fatalf("wait shard %s applied: %v", sh.id, err)
		}
		applied, ok := sh.machine.Views().LeaderTime().Get()
		if !ok || applied != ans.CommitStamp {
			t.Fatalf("applied LeaderTime = (%d, %v), want %d on %s", applied, ok, ans.CommitStamp, sh.id)
		}
		return applied
	}

	s1 := commitKey(shA, "k1")
	s2 := commitKey(shB, "k2")
	s3 := commitKey(shA, "k3")
	if s1 >= s2 || s2 >= s3 {
		t.Fatalf("stamps across shards did not strictly grow: s1=%d s2=%d s3=%d", s1, s2, s3)
	}
}

// CREATE CONSUMER ... START AT TIMESTAMP saves whether T was at or before the
// commit time. When the first event on the shard arrives a minute later (after
// the future T has passed), ensureMeta uses the saved decision rather than
// comparing T against the shard's later clock.
func TestConsumerStartAtTimestampUsesSavedDecisionOnFirstEvent(t *testing.T) {
	h, _, codes := testHalter()
	t0 := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	clk := &mutableNodeClock{now: t0}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clk, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(t.Context(), true); err != nil {
			t.Errorf("close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	tPast := t0.Add(-10 * time.Second).UTC().Format(time.RFC3339Nano)
	tFuture := t0.Add(10 * time.Second).UTC().Format(time.RFC3339Nano)
	if _, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE STREAM cs (type Nullable(STRING), payload Nullable(BYTES))"},
		{SQL: "CREATE CONSUMER c_past ON cs START AT TIMESTAMP '" + tPast + "'"},
		{SQL: "CREATE CONSUMER c_future ON cs START AT TIMESTAMP '" + tFuture + "'"},
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
		t.Fatalf("SyncAllTo: %v", err)
	}

	// Jump forward 1 minute so tFuture is now in the past when the first event
	// initializes ConsumerShardMeta on the Global Shard.
	clk.set(t0.Add(time.Minute))
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "EMIT INTO cs (type, payload) VALUES ('e1', X'01')"},
	}, nil, nil); err != nil {
		t.Fatalf("EMIT: %v", err)
	}
	if err := n.waitShardApplied(t.Context(), n.global); err != nil {
		t.Fatalf("wait global applied: %v", err)
	}

	gv, err := n.global.machine.Views().View()
	if err != nil {
		t.Fatalf("global view: %v", err)
	}
	defer func() { _ = gv.Close() }()
	cat := n.catalogs.Take(gv.CatalogVersion())
	check := func(name string, wantLatest bool) {
		t.Helper()
		nt, found, err := cat.Reader(gv.Get).Name(catalog.PublicID, name)
		if err != nil || !found {
			t.Fatalf("consumer %s lookup = (%+v, %v, %v)", name, nt, found, err)
		}
		raw, found, err := gv.Get(consumerkey.ConsumerShardMetaKey(nt.ID))
		if err != nil || !found {
			t.Fatalf("consumer %s meta lookup = (found=%v, err=%v)", name, found, err)
		}
		meta, err := consumerkey.DecodeConsumerShardMeta(raw)
		if err != nil {
			t.Fatalf("consumer %s decode meta: %v", name, err)
		}
		if meta.LatestMode != wantLatest {
			t.Fatalf("consumer %s meta.LatestMode = %v, want %v", name, meta.LatestMode, wantLatest)
		}
	}
	check("c_past", true)
	check("c_future", false)
}
