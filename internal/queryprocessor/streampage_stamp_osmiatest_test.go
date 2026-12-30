//go:build osmiatest

package queryprocessor

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// An ORDER BY <tenant_col>, _seq query that cuts off on skipped keys inside an
// async-emit delay tail populates the tenant column in the cursor row so page
// 2 resumes cleanly from next_page_token.
func TestOrderByTenantColAndSeqCutsOffOnSkippedKeys(t *testing.T) {
	testport.SetSmallPageScan(true)
	t.Cleanup(func() { testport.SetSmallPageScan(false) })

	e := newEnv(t, true)
	clk := &fixedClock{now: t0}
	p := e.start(t, clk)
	batch(t, p,
		step("CREATE TENANT TYPE tk_string AS STRING"),
		step("CREATE STREAM ts (ws tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (ws)"),
	)
	sid := mustStreamID(t, p, "ts")
	tn := mustTenantKey(t, p, "tk_string", "acme")
	tid, _ := tn.Get()
	kt := keyspace.ForTenant(tn.TypeID(), tid)

	emitIn := func(offset time.Duration, typ string) {
		t.Helper()
		clk.now = t0.Add(offset)
		if _, err := executeTx(p, t.Context(), tn, []Step{step("EMIT INTO ts (type, payload) VALUES ('" + typ + "', X'01')")}, nil, nil); err != nil {
			t.Fatalf("emit %s: %v", typ, err)
		}
	}
	emitIn(100*time.Second, "w1")
	for i := range 12 {
		emitIn(time.Duration(5000+i)*time.Second, fmt.Sprintf("skip-%d", i))
	}

	// Deliver a delayed async event whose _emitted_at falls inside the window.
	clk.now = t0.Add(5020 * time.Second)
	var eventID [16]byte
	eventID[15] = 7
	lsn := mustReadLSN(t, p.journal)
	asyncAt := t0.Add(200 * time.Second)
	deliv := commitrequest.OutboxDeliver{
		Group:  outboxkey.OutboxGroup{Src: kt, Dst: kt, Target: sid},
		Limits: commitrequest.StreamLimits{},
		Events: []commitrequest.OutboxDeliverEvent{{
			Pos:            mustOutboxPos(1),
			OriginShardID:  ids.ShardID("s_other"),
			EmittedAtStamp: ids.StampOf(asyncAt),
			Event: logentry.StreamEvent{
				EventID:      eventID,
				HasTenant:    true,
				TenantTypeID: tn.TypeID(),
				Tenant:       tid,
				EmittedAt:    ids.EpochMicrosOf(asyncAt),
				Payload:      logentry.NewEventBytes(mustTenantStreamPayload(t, p, "ts", tid)),
			},
		}},
	}
	ans, err := p.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           lsn,
		BaseCatalogVersion: ids.CatalogVersion(lsn),
		MinCommitTime:      opt.Some(ids.StampOf(asyncAt).Next()),
		StreamOps:          []commitrequest.StreamOp{deliv},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("OutboxDeliver = (%+v, %v)", ans, err)
	}
	p.adj.Release(ans.Ticket)
	<-p.storage.Wait(ans.LSN)

	lo := t0.Add(time.Second).UTC().Format(time.RFC3339Nano)
	hi := t0.Add(1000 * time.Second).UTC().Format(time.RFC3339Nano)
	sql := "SELECT _seq, ws FROM ts WHERE _emitted_at >= TIMESTAMP '" + lo + "' AND _emitted_at < TIMESTAMP '" + hi + "' ORDER BY ws, _seq"

	var (
		got   []uint64
		tok   string
		pages int
	)
	for {
		pages++
		if pages > 50 {
			t.Fatal("pagination did not terminate")
		}
		res, err := executeTx(p, t.Context(), tn, []Step{{SQL: sql, PageSize: 100, PageToken: tok}}, nil, nil)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		for _, row := range res[0].Rows {
			if gotTenant := row[1].AsString(); gotTenant != "acme" {
				t.Fatalf("page %d tenant col = %q, want acme", pages, gotTenant)
			}
			got = append(got, row[0].AsUint64())
		}
		if res[0].NextPageToken == "" {
			break
		}
		tok = res[0].NextPageToken
	}
	if pages < 2 {
		t.Fatalf("completed in %d page, want cutoff across >= 2 pages", pages)
	}
	if !slices.Equal(got, []uint64{1, 14}) {
		t.Fatalf("rows = %v, want [1 14]", got)
	}
}

func mustTenantKey(t *testing.T, p *Processor, typeName, id string) tenant.Key {
	t.Helper()
	k, err := p.ResolveTenant(t.Context(), typeName, id, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("ResolveTenant(%s, %s): %v", typeName, id, err)
	}
	return k
}

func mustTenantStreamPayload(t *testing.T, p *Processor, name, tid string) []byte {
	t.Helper()
	view, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = view.Close() }()
	cat := p.catalogs.Take(view.CatalogVersion())
	nt, found, err := cat.Reader(view.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("stream %s lookup = (%+v, %v, %v)", name, nt, found, err)
	}
	desc, found, err := cat.Reader(view.Get).Descriptor(nt.ID)
	if err != nil || !found {
		t.Fatalf("stream %s descriptor = (%v, %v)", name, found, err)
	}
	cols := desc.(*catalog.Stream).Schema.Columns
	row := make([]types.Value, len(cols))
	for i := range row {
		row[i] = types.Null()
	}
	row[0] = types.StringValue(tid)
	data, err := codec.EncodeEventColumns(cols, row)
	if err != nil {
		t.Fatalf("encode tenant stream payload for %s: %v", name, err)
	}
	return data
}
