//go:build osmiatest

package queryprocessor

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestProcessorEntryPointsPropagateTagAndTraceID(t *testing.T) {
	l := newEnv(t, true).start(t, clock.Real{})
	batch(t, l, step("CREATE TABLE tag_t (id INT64, PRIMARY KEY (id))"))

	for _, tc := range []struct {
		name  string
		tag   string
		trace string
		call  func(ctx context.Context)
	}{
		{
			name:  "FencedQueryPage",
			tag:   "qp.query",
			trace: "0af7651916cd43dd8448eb211c803101",
			call: func(ctx context.Context) {
				_, _ = l.FencedQueryPage(ctx, tenant.Key{}, fencetoken.Digest{}, "SELECT 1", nil, 0, "", discardRows{}, internalcap.MintLoopbackQuery())
			},
		},
		{
			name:  "ExecuteBatch data",
			tag:   "qp.batch",
			trace: "0af7651916cd43dd8448eb211c803102",
			call: func(ctx context.Context) {
				_, _, _ = l.ExecuteBatch(ctx, Batch{Steps: []Step{step("INSERT INTO tag_t (id) VALUES (1)")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
			},
		},
		{
			name:  "ExecuteBatch catalog",
			tag:   "qp.catalog",
			trace: "0af7651916cd43dd8448eb211c803103",
			call: func(ctx context.Context) {
				_, _, _ = l.ExecuteBatch(ctx, Batch{Steps: []Step{step("CREATE TABLE tag_cat (id INT64, PRIMARY KEY (id))")}, Auth: CatalogBatch(internalcap.MintLoopbackCatalogTx())})
			},
		},
		{
			name:  "StartJob",
			tag:   "qp.job",
			trace: "0af7651916cd43dd8448eb211c803104",
			call: func(ctx context.Context) {
				_, _, _ = l.StartJob(ctx, StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM tag_t", Cap: internalcap.MintLoopbackJob()}, nil)
			},
		},
		{
			name:  "Transaction",
			tag:   "qp.tx",
			trace: "0af7651916cd43dd8448eb211c803105",
			call: func(ctx context.Context) {
				tag, err := ids.ParseTag("qp.tx")
				if err != nil {
					t.Fatal(err)
				}
				if err := l.Transaction(ctx, Begin{Tag: opt.Some(tag), Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
					return Rollback, nil
				}); err != nil {
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantTag, err := ids.ParseTag(tc.tag)
			if err != nil {
				t.Fatal(err)
			}
			var gotTag opt.Val[ids.Tag]
			var gotTrace ids.TraceID
			calls := 0
			ctx := logging.WithTraceID(WithRequestTag(t.Context(), opt.Some(wantTag)), tc.trace)
			ctx = WithRequestObserver(ctx, func(tag opt.Val[ids.Tag], trace ids.TraceID) {
				calls++
				gotTag = tag
				gotTrace = trace
			})
			tc.call(ctx)
			if calls != 1 {
				t.Fatalf("observed %d account.Request values, want 1", calls)
			}
			if got, ok := gotTag.Get(); !ok || got != wantTag {
				t.Fatalf("account.Request.Tag = (%v, %t), want (%v, true)", got, ok, wantTag)
			}
			if gotTrace != ids.TraceID(tc.trace) {
				t.Fatalf("account.Request.TraceID = %q, want %q", gotTrace, tc.trace)
			}
		})
	}
}
