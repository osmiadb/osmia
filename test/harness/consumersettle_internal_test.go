package harness

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type fakeQueryDB struct {
	osmiav1connect.DatabaseServiceClient
	query func(context.Context, *osmiav1.QueryRequest) (osmiav1connect.DatabaseServiceQueryClientStream, error)
}

func (f fakeQueryDB) Query(ctx context.Context, req *osmiav1.QueryRequest) (osmiav1connect.DatabaseServiceQueryClientStream, error) {
	return f.query(ctx, req)
}

func remoteReasonErr(t *testing.T, code connect.Code, reason string) error {
	t.Helper()
	det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reason})
	if err != nil {
		t.Fatalf("NewErrorDetail: %v", err)
	}
	return connect.NewError(code, "remote test error").WithDetail(det).WithRemote()
}

func TestSettleDueErrorBranches(t *testing.T) {
	otherErr := remoteReasonErr(t, connect.CodeInvalidArgument, reasons.InvalidRequest.Reason())
	cases := []struct {
		name      string
		cancelCtx bool
		queryErr  error
		wantErr   bool
		wantIs    error
		wantSub   string
	}{
		{
			name:     "LEADER_UNAVAILABLE keeps delivery and returns nil",
			queryErr: remoteReasonErr(t, connect.CodeUnavailable, reasons.LeaderUnavailable.Reason()),
		},
		{
			name:     "SERVER_BUSY keeps delivery and returns nil",
			queryErr: remoteReasonErr(t, connect.CodeResourceExhausted, reasons.ServerBusy.Reason()),
		},
		{
			name:     "SNAPSHOT_EXPIRED keeps delivery and returns nil",
			queryErr: remoteReasonErr(t, connect.CodeAborted, reasons.SnapshotExpired.Reason()),
		},
		{
			name:     "other remote reason returns error",
			queryErr: otherErr,
			wantErr:  true,
			wantIs:   otherErr,
			wantSub:  "check delivery expiry",
		},
		{
			name:      "cancelled context returns error",
			cancelCtx: true,
			wantErr:   true,
			wantIs:    context.Canceled,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.cancelCtx {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			rec := &recorder{}
			cw := &consumerWorker{
				w:        1,
				consumer: "c_test",
				rec:      rec,
				client: &serverClient{
					db: fakeQueryDB{
						query: func(qctx context.Context, _ *osmiav1.QueryRequest) (osmiav1connect.DatabaseServiceQueryClientStream, error) {
							if tc.cancelCtx {
								return osmiav1connect.DatabaseServiceQueryClientStream{}, qctx.Err()
							}
							return osmiav1connect.DatabaseServiceQueryClientStream{}, tc.queryErr
						},
					},
				},
				kept: []keptDelivery{{
					msg:      &osmiav1.DeliveredMessage{Seq: 7, DeliverCount: 1, Receipt: "rcpt"},
					deadline: clock.Real{}.MonoNow().Add(-time.Second),
				}},
			}
			err := cw.settleDue(ctx)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("settleDue() = nil, want error")
				}
				if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
					t.Fatalf("settleDue() error = %v, want errors.Is(%v)", err, tc.wantIs)
				}
				if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("settleDue() error = %q, want substring %q", err.Error(), tc.wantSub)
				}
			} else if err != nil {
				t.Fatalf("settleDue() = %v, want nil", err)
			}
			if len(cw.kept) != 1 {
				t.Fatalf("len(cw.kept) = %d, want 1", len(cw.kept))
			}
			if got := rec.consumeCount(); got != 0 {
				t.Fatalf("consumeCount = %d, want 0", got)
			}
		})
	}
}
