package server

import (
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
)

func TestParseMinCatalogVersionHeader(t *testing.T) {
	valid := []struct {
		raw  string
		want uint64
	}{
		{"0", 0},
		{"1", 1},
		{"42", 42},
		{strconv.FormatUint(math.MaxUint64, 10), math.MaxUint64},
	}
	for _, tc := range valid {
		var h connect.Header
		h.Set(minCatalogVersionHeader, tc.raw)
		got, set, err := parseMinCatalogVersionHeader(&h)
		if err != nil || !set || got != tc.want {
			t.Errorf("parseMinCatalogVersionHeader(%q) = (%d, %v, %v), want (%d, true, nil)", tc.raw, got, set, err, tc.want)
		}
	}

	var empty connect.Header
	if got, set, err := parseMinCatalogVersionHeader(&empty); err != nil || set || got != 0 {
		t.Errorf("parseMinCatalogVersionHeader(absent) = (%d, %v, %v), want (0, false, nil)", got, set, err)
	}

	invalid := []string{
		"",
		"-1",
		"+1",
		" 1",
		"1 ",
		"abc",
		"0x10",
		"1.5",
		"18446744073709551616",
	}
	for _, raw := range invalid {
		var h connect.Header
		h.Set(minCatalogVersionHeader, raw)
		_, _, err := parseMinCatalogVersionHeader(&h)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.InvalidValue {
			t.Errorf("parseMinCatalogVersionHeader(%q) = %v, want INVALID_VALUE", raw, err)
		}
	}

	var dup connect.Header
	dup.Add(minCatalogVersionHeader, "1")
	dup.Add(minCatalogVersionHeader, "2")
	if _, _, err := parseMinCatalogVersionHeader(&dup); err == nil {
		t.Fatal("parseMinCatalogVersionHeader(duplicate) succeeded, want INVALID_VALUE")
	} else if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Errorf("parseMinCatalogVersionHeader(duplicate) = %v, want INVALID_VALUE", err)
	}
}

func TestMinCatalogVersionReturnsLeaderUnavailableWhileStartingOrStopping(t *testing.T) {
	reg, err := metrics.NewRegistry(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	h, _, _ := testHalter()
	d := Deps{Config: config.Config{InMemory: true}, Logger: logging.New(io.Discard, slog.LevelInfo), Halt: h}
	st := newState(d)
	db := newDatabaseService(d, st.conns)
	hs := newHTTPServer(d, reg, st, db, newTestService(d))
	ts := httptest.NewServer(hs.Handler)
	t.Cleanup(ts.Close)

	cc := connect.NewClient(connecthttp.NewTransport(&http.Client{}, ts.URL, connecthttp.WithProtoJSON()))
	cl := osmiav1connect.NewDatabaseServiceClient(cc)

	check := func(phaseName string) {
		t.Helper()
		for _, hdr := range []string{"1", "not-a-number"} {
			ctx, info := connect.NewClientContext(t.Context())
			info.RequestHeader().Set(minCatalogVersionHeader, hdr)
			_, err := cl.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
			})
			ce, ok := errors.AsType[*connect.Error](err)
			if !ok || ce.Code() != connect.CodeUnavailable {
				t.Fatalf("%s ExecuteTx with %q = %v, want UNAVAILABLE", phaseName, hdr, err)
			}
			var gotReason string
			for _, det := range ce.Details() {
				if m, derr := connectproto.UnmarshalErrorDetail(det); derr == nil {
					if ei, ok := m.(*errdetails.ErrorInfo); ok {
						gotReason = ei.GetReason()
					}
				}
			}
			if gotReason != reasons.LeaderUnavailable.Reason() {
				t.Fatalf("%s ExecuteTx with %q reason = %q, want LEADER_UNAVAILABLE", phaseName, hdr, gotReason)
			}
		}
	}

	// Phase starting (st.starting() == true, leader == nil).
	check("starting")

	// Phase stopping.
	st.serving(t.Context(), "127.0.0.1:0")
	st.conns.stop()
	st.stopping(t.Context())
	check("stopping")
}
