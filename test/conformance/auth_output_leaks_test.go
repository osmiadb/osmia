package conformance

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/binary"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type wireCaptureTransport struct {
	base   http.RoundTripper
	header http.Header
	mu     sync.Mutex
	frames [][]byte
}

func (w *wireCaptureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, vs := range w.header {
		r.Header[k] = vs
	}
	r.Header.Set("Accept-Encoding", "identity")
	r.Header.Set("Grpc-Accept-Encoding", "identity")
	resp, err := w.base.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	raw, rerr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if rerr != nil {
		return nil, rerr
	}
	w.mu.Lock()
	captureHeader := func(hdr http.Header) {
		for k, vs := range hdr {
			for _, v := range vs {
				w.frames = append(w.frames, []byte(k+": "+v))
				if strings.EqualFold(k, "grpc-status-details-bin") {
					if decoded, derr := decodeBase64Details(v); derr == nil {
						w.frames = append(w.frames, decoded)
					}
				}
			}
		}
	}
	captureHeader(resp.Header)
	captureHeader(resp.Trailer)
	w.frames = append(w.frames, raw)
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		if plain, gerr := gunzipAll(raw); gerr == nil {
			w.frames = append(w.frames, plain)
		}
	}
	if strings.EqualFold(resp.Header.Get("Grpc-Encoding"), "gzip") {
		w.frames = append(w.frames, decodeGRPCGzipFrames(raw)...)
	}
	w.mu.Unlock()
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	return resp, nil
}

func decodeBase64Details(v string) ([]byte, error) {
	if b, err := base64.RawStdEncoding.DecodeString(v); err == nil {
		return b, nil
	}
	return base64.StdEncoding.DecodeString(v)
}

func gunzipAll(data []byte) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	plain, rerr := io.ReadAll(gr)
	cerr := gr.Close()
	if rerr != nil {
		return nil, rerr
	}
	return plain, cerr
}

func decodeGRPCGzipFrames(raw []byte) [][]byte {
	var out [][]byte
	for at := 0; at+5 <= len(raw); {
		compressed := raw[at]
		n := int(binary.BigEndian.Uint32(raw[at+1 : at+5]))
		at += 5
		if n < 0 || at+n > len(raw) {
			break
		}
		payload := raw[at : at+n]
		at += n
		if compressed == 1 {
			if plain, err := gunzipAll(payload); err == nil {
				out = append(out, plain)
			}
		}
	}
	return out
}

func (w *wireCaptureTransport) scanForToken(t *testing.T, needle string) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, f := range w.frames {
		if bytes.Contains(f, []byte(needle)) {
			t.Errorf("wire response frame %d leaked %q", i, needle)
		}
	}
}

type fakeRoundTripper func(*http.Request) (*http.Response, error)

func (f fakeRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWireCaptureTransportDetectsGzipAndTrailerLeaks(t *testing.T) {
	parallel(t)
	const needle = "osmia_tok_"
	const secret = needle + "SECRET_DETAIL"
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte(secret))
	_ = gw.Close()

	grpcFrame := make([]byte, 5+gzBuf.Len())
	grpcFrame[0] = 1
	binary.BigEndian.PutUint32(grpcFrame[1:5], uint32(gzBuf.Len()))
	copy(grpcFrame[5:], gzBuf.Bytes())

	for _, tc := range []struct {
		name    string
		header  http.Header
		trailer http.Header
		body    []byte
	}{
		{
			name:   "http_gzip_body",
			header: http.Header{"Content-Encoding": {"gzip"}},
			body:   gzBuf.Bytes(),
		},
		{
			name:   "grpc_gzip_frame",
			header: http.Header{"Grpc-Encoding": {"gzip"}},
			body:   grpcFrame,
		},
		{
			name:    "grpc_message_trailer",
			trailer: http.Header{"Grpc-Message": {secret}},
		},
		{
			name:    "grpc_status_details_bin_trailer",
			trailer: http.Header{"Grpc-Status-Details-Bin": {base64.RawStdEncoding.EncodeToString([]byte("msg:" + secret))}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capTr := &wireCaptureTransport{
				base: fakeRoundTripper(func(r *http.Request) (*http.Response, error) {
					if r.Header.Get("Accept-Encoding") != "identity" || r.Header.Get("Grpc-Accept-Encoding") != "identity" {
						t.Errorf("expected identity encoding headers, got %v", r.Header)
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     tc.header,
						Trailer:    tc.trailer,
						Body:       io.NopCloser(bytes.NewReader(tc.body)),
					}, nil
				}),
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://example.invalid/rpc", nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := capTr.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			found := false
			capTr.mu.Lock()
			for _, f := range capTr.frames {
				if bytes.Contains(f, []byte(needle)) {
					found = true
					break
				}
			}
			capTr.mu.Unlock()
			if !found {
				t.Fatalf("wireCaptureTransport missed %q in %s", needle, tc.name)
			}
		})
	}
}

func scanDataDirForPrefix(t *testing.T, dir, needle string, exclude ...string) {
	t.Helper()
	skip := make(map[string]bool, len(exclude))
	for _, name := range exclude {
		skip[name] = true
	}
	nb := []byte(needle)
	overlap := len(nb) - 1
	buf := make([]byte, 32*1024+overlap)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() || !d.Type().IsRegular() || skip[d.Name()] {
			return nil
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		carry := 0
		for {
			n, rerr := f.Read(buf[carry:])
			chunk := buf[:carry+n]
			if n > 0 && bytes.Contains(chunk, nb) {
				rel, _ := filepath.Rel(dir, path)
				t.Errorf("on-disk file %q leaked %q", rel, needle)
				break
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				_ = f.Close()
				return rerr
			}
			if len(chunk) >= overlap {
				copy(buf[:overlap], chunk[len(chunk)-overlap:])
				carry = overlap
			} else {
				copy(buf[:len(chunk)], chunk)
				carry = len(chunk)
			}
		}
		return f.Close()
	})
	if err != nil {
		t.Fatalf("scan %s: %v", dir, err)
	}
}

func TestAuthOutputLeaksAcrossWireLogsSysviewsAndDisk(t *testing.T) {
	parallel(t)
	const needle = "osmia_tok_"
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	s := &osmiaServer{p: startOsmia(t, []string{"--data-dir", dir, "--listen", listenAnyPort, "--auth", "--log-level", "debug"}, nil)}
	s.addr = s.p.awaitStarted(t)

	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		_ = s.stop(t)
		t.Fatal(err)
	}
	newCaptured := func(token string) (*client, *wireCaptureTransport) {
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &protocols}
		t.Cleanup(tr.CloseIdleConnections)
		capTr := &wireCaptureTransport{
			base:   tr,
			header: http.Header{"Authorization": {"Bearer " + token}},
		}
		hc := &http.Client{Transport: capTr}
		cc := connect.NewClient(connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithGRPC(), connecthttp.WithReadMaxBytes(clientReadMaxBytes)))
		return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), srv: s, mode: sendBatch}, capTr
	}

	admin, adminWire := newCaptured(string(rawAdmin))
	appTok, appHex := makeBearerToken(t)
	badTok, _ := makeBearerToken(t)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "cat-setup",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
			sqlStep("CREATE ROLE app"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
			sqlStep("GRANT INSERT ON TABLE public.t TO app"),
			sqlStep("CREATE TOKEN app_tok WITH (role = 'app', sha256 = '" + appHex + "')"),
		},
	}); err != nil {
		_ = s.stop(t)
		t.Fatalf("admin setup: %v", err)
	}
	app, appWire := newCaptured(appTok)
	bad, badWire := newCaptured(badTok)

	// Invalid CREATE TOKEN and ALTER TOKEN passing plaintext osmia_tok_ values as sha256.
	for _, badSQL := range []string{
		"CREATE TOKEN leak1 WITH (role = 'app', sha256 = '" + appTok + "')",
		"ALTER TOKEN app_tok SET (sha256 = '" + badTok + "')",
	} {
		res, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{sqlStep(badSQL)},
		})
		out := outcomeOf(t, "ExecuteCatalogTx", res, err)
		if out.code == 0 {
			t.Errorf("%s succeeded unexpectedly", badSQL)
		}
		if strings.Contains(err.Error(), needle) {
			t.Errorf("%s leaked %q in error %q", badSQL, needle, err.Error())
		}
		for k, v := range out.metadata {
			if strings.Contains(k, needle) || strings.Contains(v, needle) {
				t.Errorf("%s leaked %q in metadata %s=%s", badSQL, needle, k, v)
			}
		}
	}

	// Bad bearer request.
	if out := bad.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("t1"),
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")},
	}); out.code != connect.CodeUnauthenticated {
		t.Errorf("bad bearer = %s, want Unauthenticated", out)
	}

	// Authorized keyed write followed by unauthorized replay probe.
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-leak-check",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")},
	}); out.code != 0 {
		t.Errorf("app insert: %s", out)
	}
	if out := bad.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-leak-check",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (2)")},
	}); out.code != connect.CodeUnauthenticated {
		t.Errorf("bad replay probe = %s, want Unauthenticated", out)
	}

	// Inspect system.* auth views for any token prefix.
	for _, view := range []string{"system.tokens", "system.roles", "system.role_grants", "system.role_members"} {
		_, page := admin.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM " + view})
		for _, col := range page.GetColumns() {
			if strings.Contains(col.GetName(), needle) {
				t.Errorf("%s column %q leaked %q", view, col.GetName(), needle)
			}
		}
		for ri, row := range page.GetRows() {
			for ci, cell := range row.GetValues() {
				if strings.Contains(cell.String(), needle) {
					t.Errorf("%s row %d col %d leaked %q", view, ri, ci, needle)
				}
			}
		}
	}

	if code := s.stop(t); code != 0 {
		t.Fatalf("server exited with %d, want 0", code)
	}

	// Scan captured wire frames, server JSON logs, and all on-disk files (excluding admin-token).
	adminWire.scanForToken(t, needle)
	appWire.scanForToken(t, needle)
	badWire.scanForToken(t, needle)
	for i, l := range s.p.logLines() {
		if strings.Contains(l.text, needle) {
			t.Errorf("server log line %d leaked %q: %q", i, needle, l.text)
		}
	}
	scanDataDirForPrefix(t, dir, needle, "admin-token")
}
