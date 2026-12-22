package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
)

// The node reads the fence of a tenant from the Adjudicator of its shard,
// and counts the fenced tenants of each Tenant Shard in
// osmia_fenced_tenants, with no series of the Meta Shard or of the Global
// Shard. A new term reads the fences from the state, so a fence lasts
// across a restart.
func TestTheNodeKnowsTheFencesOfTheTenantsAcrossARestart(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{1}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	token, err := fencetoken.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	open := func(reg *metrics.Registry) (*Node, *queryprocessor.Processor) {
		t.Helper()
		n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Metrics: reg, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		return n, lead
	}
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, lead := open(reg)
	tn := tkTenant(t, lead, "a")
	id, _ := tn.Get()
	if _, _, err := lead.ExecuteBatch(t.Context(), queryprocessor.Batch{Tenant: tn, Steps: []queryprocessor.Step{{SQL: "FENCE TENANT"}}, Fence: token, Auth: queryprocessor.DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatalf("FENCE TENANT: %v", err)
	}
	fence, fenced, err := n.LookupTenantFence(tn.TypeID(), id)
	if err != nil || !fenced || fence.TokenDigest != token.Sum() {
		t.Fatalf("LookupTenantFence = %+v, %t, %v, want the fence of the token", fence, fenced, err)
	}
	shard := shardmap.Default().ShardForTenant(tn.TypeID(), id)
	counts := map[ids.ShardID]int{}
	for _, c := range n.FencedTenantCount() {
		counts[c.ShardID] = c.Count
	}
	if len(counts) != len(shardmap.DefaultDataShardIDs()) || counts[shard] != 1 {
		t.Fatalf("FencedTenantCount = %v, want each Data Shard but the Global Shard, with 1 on %s", counts, shard)
	}
	lines := scrapeMetricLines(t, reg)
	if got, want := lines[fmt.Sprintf(`osmia_fenced_tenants{shard_id=%q}`, shard)], fmt.Sprintf(`osmia_fenced_tenants{shard_id=%q} 1`, shard); got != want {
		t.Errorf("/metrics has %q, want %q", got, want)
	}
	for _, id := range []string{string(shardmap.MetaID), string(shardmap.GlobalID)} {
		if got, ok := lines[fmt.Sprintf(`osmia_fenced_tenants{shard_id=%q}`, id)]; ok {
			t.Errorf("/metrics has %q, a series of a shard that holds no tenant", got)
		}
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("close node: %v", err)
	}

	n, lead = open(nil)
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	again, fenced, err := n.LookupTenantFence(tn.TypeID(), id)
	if err != nil || !fenced || again != fence {
		t.Fatalf("LookupTenantFence after the restart = %+v, %t, %v, want %+v", again, fenced, err, fence)
	}
	_, err = executeTx(lead, t.Context(), tn, []queryprocessor.Step{{SQL: "SELECT 1"}, {SQL: "UNFENCE TENANT FORCE"}}, nil, nil)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.TenantFenced {
		t.Fatalf("a batch without a token after the restart = %v, want TENANT_FENCED", err)
	}
}

// The Adjudicator of a term reads no fence while the node does not lead
// the shard: TenantFence fails with LEADER_UNAVAILABLE, so a check of the
// fence of the last entry does not take the end of the leadership for a
// tenant that is not fenced.
func TestTheFenceOfATenantNeedsTheLeadership(t *testing.T) {
	a := termAdjudicator{sh: &shardUnit{id: "shard_1"}}
	_, fenced, err := a.TenantFence(keyspace.ForTenant(1, "a"))
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable || fenced {
		t.Fatalf("TenantFence of a shard that the node does not lead = %t, %v, want LEADER_UNAVAILABLE", fenced, err)
	}
}
