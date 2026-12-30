//go:build osmiatest

package server

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func scrapeRPCDurationSum(t *testing.T, reg *metrics.Registry, method string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	needle := `osmia_rpc_request_duration_seconds_sum{method="` + method + `"} `
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if val, ok := strings.CutPrefix(line, needle); ok {
			f, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
			if err != nil {
				t.Fatalf("parse %q: %v", line, err)
			}
			return f
		}
	}
	t.Fatalf("metric %q not found in:\n%s", needle, rec.Body.String())
	return 0
}

func TestMetricsInterceptorDurationIgnoresBackwardWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		defer testport.SetOSClock(w0)()

		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		mw := metricsInterceptor(Deps{}, reg)
		handler := mw(func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			testport.SetOSClock(w0.Add(-time.Hour))
			<-clock.NewElapsedTimer(250 * time.Millisecond).C()
			return nil
		})
		if err := handler(t.Context(), connect.Spec{
			Procedure:  "/osmia.v1.DatabaseService/ExecuteTx",
			StreamType: connect.StreamTypeUnary,
		}, nil); err != nil {
			t.Fatalf("handler: %v", err)
		}
		got := scrapeRPCDurationSum(t, reg, "ExecuteTx")
		if math.Abs(got-0.25) > 1e-9 {
			t.Fatalf("osmia_rpc_request_duration_seconds_sum = %.9f, want 0.250000000", got)
		}
	})
}
