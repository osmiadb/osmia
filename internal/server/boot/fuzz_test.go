package boot

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) take() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	b.buf.Reset()
	return s
}

func gzipBytes(f *testing.F, raw []byte) []byte {
	f.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		f.Fatalf("gzip seed write: %v", err)
	}
	if err := zw.Close(); err != nil {
		f.Fatalf("gzip seed close: %v", err)
	}
	return buf.Bytes()
}

func FuzzConnectHTTPJSON(f *testing.F) {
	var logBuf lockedBuffer
	var haltMu sync.Mutex
	var haltCodes []int
	logger := logging.New(&logBuf, slog.LevelInfo)
	h := halt.New(logger, func(code int) {
		haltMu.Lock()
		haltCodes = append(haltCodes, code)
		haltMu.Unlock()
	})
	d, err := withInMemory(server.Deps{
		Config: config.Config{Listen: "127.0.0.1:0", InMemory: true},
		Logger: logger,
		Clock:  clock.Real{},
		Halt:   h,
	})
	if err != nil {
		f.Fatalf("withInMemory: %v", err)
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		f.Fatalf("make metrics registry: %v", err)
	}
	fsys, setOnSpace, stopDisk, err := disk(vfs.NewMem(), d.Halt, d.Config.DataDir, d.Clock)
	if err != nil {
		f.Fatalf("disk: %v", err)
	}
	n, err := openNode(context.Background(), d, fsys, reg, backgroundtest.New(f, d.Clock), nil)
	if err != nil {
		f.Fatalf("openNode: %v", err)
	}
	setOnSpace(n.RefreshDiskSpace)
	lead, err := n.Lead(context.Background())
	if err != nil {
		f.Fatalf("Lead: %v", err)
	}
	f.Cleanup(func() {
		setOnSpace(nil)
		if cerr := n.Close(context.Background(), false); cerr != nil {
			f.Errorf("close node: %v", cerr)
		}
		fsys.Close()
		stopDisk()
	})

	srv := server.New(d, reg)
	srv.Attach(lead, n.Delivery(), n, n, nil)
	srv.Serving(context.Background(), "127.0.0.1:0")
	handler := srv.Handler()
	logBuf.take()

	procedures := []string{
		"/osmia.v1.DatabaseService/GetServerInfo",
		"/osmia.v1.DatabaseService/ExecuteTx",
		"/osmia.v1.DatabaseService/Query",
		"/osmia.v1.DatabaseService/Transaction",
		"/osmia.v1.DatabaseService/UnknownMethod",
	}

	f.Add(uint8(0), "application/json", "", []byte(`{}`))
	f.Add(uint8(0), "application/json", "gzip", gzipBytes(f, []byte(`{}`)))
	f.Add(uint8(0), "application/json", "gzip", []byte("not-gzip"))
	f.Add(uint8(0), "application/json", "bogus", []byte(`{}`))
	f.Add(uint8(1), "application/json", "", []byte(`{"statements":[{"sql":"SELECT 1"}]}`))
	f.Add(uint8(1), "application/json", "", []byte(`{"statements":[{"sql":"SELECT $1","params":[{"decimalValue":"bad"}]}]}`))
	f.Add(uint8(1), "application/json", "", []byte(`{`))
	f.Add(uint8(1), "application/json", "", []byte{})
	f.Add(uint8(1), "application/json; charset=utf-8", "", []byte(`{"unknownField":123}`))
	f.Add(uint8(1), "text/plain", "", []byte(`{"statements":[]}`))
	f.Add(uint8(0), "application/grpc", "", []byte{1, 0, 0, 0, 3, 'b', 'a', 'd'})
	f.Add(uint8(0), "application/grpc", "", []byte{0, 0, 1})
	f.Add(uint8(2), "application/connect+json", "", []byte{0, 0, 0, 0, 2, '{', '}'})
	f.Add(uint8(2), "application/connect+json", "", []byte{1, 0, 0, 0, 3, 'b', 'a', 'd'})
	f.Add(uint8(3), "application/connect+json", "", []byte{0, 0, 0, 0, 2, '{', '}'})
	f.Add(uint8(4), "application/json", "", []byte(`{}`))

	f.Fuzz(func(t *testing.T, procIdx uint8, contentType, contentEncoding string, body []byte) {
		proc := procedures[int(procIdx)%len(procedures)]
		req := httptest.NewRequest(http.MethodPost, "http://pipe"+proc, bytes.NewReader(body))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if contentEncoding != "" {
			req.Header.Set("Content-Encoding", contentEncoding)
		}
		req.Header.Set("Connect-Protocol-Version", "1")

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code == http.StatusInternalServerError {
			t.Fatalf("POST %s (ct=%q ce=%q) returned HTTP 500: body=%q", proc, contentType, contentEncoding, rec.Body.String())
		}
		res := rec.Result()
		grpcStatus := res.Header.Get("Grpc-Status")
		grpcTrailerStatus := res.Trailer.Get("Grpc-Status")
		if err := res.Body.Close(); err != nil {
			t.Fatalf("close recorded response body: %v", err)
		}
		if grpcStatus == "13" || grpcTrailerStatus == "13" {
			t.Fatalf("POST %s (ct=%q ce=%q) returned gRPC INTERNAL (status 13)", proc, contentType, contentEncoding)
		}
		if rec.Code >= http.StatusBadRequest && strings.Contains(rec.Header().Get("Content-Type"), "json") {
			var errResp struct {
				Code    string `json:"code"`
				Details []struct {
					Value struct {
						Reason string `json:"reason"`
					} `json:"value"`
				} `json:"details"`
			}
			if json.Unmarshal(rec.Body.Bytes(), &errResp) == nil {
				if errResp.Code == "internal" {
					t.Fatalf("POST %s (ct=%q ce=%q) returned Connect code=internal: body=%q", proc, contentType, contentEncoding, rec.Body.String())
				}
				for _, det := range errResp.Details {
					if det.Value.Reason == reasons.Internal.Reason() {
						t.Fatalf("POST %s (ct=%q ce=%q) returned INTERNAL reason: body=%q", proc, contentType, contentEncoding, rec.Body.String())
					}
				}
			}
		}
		if logged := logBuf.take(); strings.Contains(logged, `"internal_error"`) {
			t.Fatalf("POST %s (ct=%q ce=%q) logged internal_error:\n%s", proc, contentType, contentEncoding, logged)
		}
		haltMu.Lock()
		nHalts := len(haltCodes)
		haltMu.Unlock()
		if nHalts != 0 {
			t.Fatalf("POST %s (ct=%q ce=%q) halted server with codes %v", proc, contentType, contentEncoding, haltCodes)
		}
	})
}
