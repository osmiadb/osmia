package objstore_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

func TestS3RejectsNonMethodPreservingRedirects(t *testing.T) {
	marker := backupfmt.MarkerKey()
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		for _, isolate := range []bool{true, false} {
			name := http.StatusText(status) + "_isolate_" + map[bool]string{true: "true", false: "false"}[isolate]
			t.Run(name, func(t *testing.T) {
				var loginGets atomic.Int64
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/login" && r.Method == http.MethodGet {
						loginGets.Add(1)
						w.WriteHeader(http.StatusOK)
						_, _ = io.WriteString(w, "login page")
						return
					}
					if r.Method == http.MethodPut {
						w.Header().Set("Location", "/login")
						w.WriteHeader(status)
						return
					}
					w.WriteHeader(http.StatusInternalServerError)
				}))
				t.Cleanup(srv.Close)

				st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
					LookupEnv: mapLookup(map[string]string{
						"AWS_REGION":            "us-east-1",
						"AWS_ACCESS_KEY_ID":     "k",
						"AWS_SECRET_ACCESS_KEY": "s",
						"AWS_ENDPOINT_URL_S3":   srv.URL,
					}),
					IsolateEnv: isolate,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				t.Cleanup(func() { _ = st.Close() })

				for _, tc := range []struct {
					op   string
					call func() error
				}{
					{"put", func() error { return st.Put(t.Context(), marker, []byte("payload")) }},
					{"put_exclusive", func() error { return st.PutExclusive(t.Context(), marker, []byte("payload")) }},
				} {
					err := tc.call()
					if err == nil {
						t.Fatalf("%s unexpectedly succeeded on HTTP %d redirect", tc.op, status)
					}
					se, ok := errors.AsType[*objstore.StoreError](err)
					if !ok {
						t.Fatalf("%s err = %T (%v), want *StoreError", tc.op, err, err)
					}
					if code, ok := se.StatusCode.Get(); !ok || code != status {
						t.Fatalf("%s StatusCode = %v (ok=%t), want %d", tc.op, code, ok, status)
					}
				}
				if got := loginGets.Load(); got != 0 {
					t.Fatalf("server received %d GET /login requests, want 0", got)
				}
			})
		}
	}

	t.Run("follows_307_and_308_preserving_method", func(t *testing.T) {
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			var targetDeletes atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/target" {
					if r.Method != http.MethodDelete {
						w.WriteHeader(http.StatusMethodNotAllowed)
						return
					}
					targetDeletes.Add(1)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				w.Header().Set("Location", "/target")
				w.WriteHeader(status)
			}))
			t.Cleanup(srv.Close)

			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":            "us-east-1",
					"AWS_ACCESS_KEY_ID":     "k",
					"AWS_SECRET_ACCESS_KEY": "s",
					"AWS_ENDPOINT_URL_S3":   srv.URL,
				}),
				IsolateEnv: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Delete(t.Context(), marker); err != nil {
				t.Fatalf("HTTP %d Delete failed: %v", status, err)
			}
			if got := targetDeletes.Load(); got != 1 {
				t.Fatalf("HTTP %d target DELETE count = %d, want 1", status, got)
			}
		}
	})

	t.Run("imds_rejects_even_307_redirect", func(t *testing.T) {
		var trapHits atomic.Int64
		imdsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/trap" {
				trapHits.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "RoleFromTrap")
				return
			}
			w.Header().Set("Location", "/trap")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}))
		t.Cleanup(imdsSrv.Close)

		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                        "us-east-1",
				"AWS_ENDPOINT_URL_S3":               imdsSrv.URL,
				"AWS_EC2_METADATA_SERVICE_ENDPOINT": imdsSrv.URL,
			}),
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("x")); err == nil {
			t.Fatal("Put succeeded when IMDS returned 307")
		}
		if got := trapHits.Load(); got != 0 {
			t.Fatalf("IMDS followed 307 redirect (%d hits to /trap)", got)
		}
	})

	t.Run("cross_host_307_and_308_strip_sensitive_headers", func(t *testing.T) {
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			rt := &recordingTransport{
				handler: func(r *http.Request, _ string) (*http.Response, error) {
					switch r.URL.Host {
					case "origin.invalid":
						if r.URL.Path == "/back" {
							return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
						}
						return &http.Response{
							StatusCode: status,
							Header:     http.Header{"Location": {"http://other.invalid/hop"}},
							Body:       http.NoBody,
						}, nil
					case "other.invalid":
						return &http.Response{
							StatusCode: status,
							Header:     http.Header{"Location": {"http://origin.invalid/back"}},
							Body:       http.NoBody,
						}, nil
					default:
						return &http.Response{StatusCode: http.StatusInternalServerError, Header: http.Header{}, Body: http.NoBody}, nil
					}
				},
			}
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":            "us-east-1",
					"AWS_ACCESS_KEY_ID":     "k",
					"AWS_SECRET_ACCESS_KEY": "s",
					"AWS_SESSION_TOKEN":     "sess-tok",
					"AWS_ENDPOINT_URL_S3":   "http://origin.invalid",
					"AWS_S3_USE_PATH_STYLE": "true",
				}),
				Transport:  rt,
				IsolateEnv: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Delete(t.Context(), marker); err != nil {
				t.Fatalf("HTTP %d Delete failed: %v", status, err)
			}
			reqs := rt.snapshot()
			if len(reqs) != 3 {
				t.Fatalf("HTTP %d got %d requests, want 3: %+v", status, len(reqs), reqs)
			}
			for _, req := range reqs[1:] {
				for _, h := range []string{"Authorization", "X-Amz-Security-Token", "Cookie"} {
					if v := req.header.Get(h); v != "" {
						t.Fatalf("HTTP %d hop %s retained %s=%q", status, req.url, h, v)
					}
				}
			}
		}
	})
}

type recordedHTTPReq struct {
	method string
	url    string
	host   string
	header http.Header
	body   string
}

type recordingTransport struct {
	mu      sync.Mutex
	reqs    []recordedHTTPReq
	handler func(*http.Request, string) (*http.Response, error)
}

func (rt *recordingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body string
	if r.Body != nil {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		body = string(b)
	}
	rt.mu.Lock()
	rt.reqs = append(rt.reqs, recordedHTTPReq{
		method: r.Method,
		url:    r.URL.String(),
		host:   r.URL.Host,
		header: r.Header.Clone(),
		body:   body,
	})
	rt.mu.Unlock()
	return rt.handler(r, body)
}

func (rt *recordingTransport) snapshot() []recordedHTTPReq {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return slices.Clone(rt.reqs)
}

func assertNoIMDSRequests(t *testing.T, reqs []recordedHTTPReq) {
	t.Helper()
	for _, req := range reqs {
		if strings.Contains(req.host, "169.254.169.254") || strings.Contains(req.host, "fd00:ec2::254") {
			t.Fatalf("unexpected IMDS request: %s %s", req.method, req.url)
		}
	}
}

func xmlResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/xml"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestS3IsolatesAmbientProxyAndProfileHome(t *testing.T) {
	marker := backupfmt.MarkerKey()

	t.Run("ambient_proxy_ignored_without_custom_transport", func(t *testing.T) {
		var poisonedHits atomic.Int64
		poisonedProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			poisonedHits.Add(1)
			w.WriteHeader(http.StatusBadGateway)
		}))
		t.Cleanup(poisonedProxy.Close)

		var goodProxyHits atomic.Int64
		goodProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			goodProxyHits.Add(1)
			if r.Method == http.MethodPut {
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(goodProxy.Close)

		var imdsHits atomic.Int64
		imdsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			imdsHits.Add(1)
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(imdsSrv.Close)

		t.Setenv("HTTP_PROXY", poisonedProxy.URL)
		t.Setenv("http_proxy", poisonedProxy.URL)
		t.Setenv("HTTPS_PROXY", poisonedProxy.URL)
		t.Setenv("https_proxy", poisonedProxy.URL)
		t.Setenv("NO_PROXY", "")
		t.Setenv("no_proxy", "")

		// IsolateEnv=true with nil Transport must ignore ambient HTTP_PROXY even
		// for non-loopback hosts (which Go's http.ProxyFromEnvironment proxies).
		isoSt, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":            "us-east-1",
				"AWS_ACCESS_KEY_ID":     "k",
				"AWS_SECRET_ACCESS_KEY": "s",
				"AWS_ENDPOINT_URL_S3":   "http://s3.invalid",
			}),
			IsolateEnv: true,
		})
		if err != nil {
			t.Fatalf("Open isolated: %v", err)
		}
		t.Cleanup(func() { _ = isoSt.Close() })
		_ = isoSt.Put(t.Context(), marker, []byte("x"))
		if got := poisonedHits.Load(); got != 0 {
			t.Fatalf("IsolateEnv=true sent %d requests through poisoned ambient HTTP_PROXY", got)
		}

		// IsolateEnv=false routes S3 through LookupEnv's HTTP_PROXY, not ambient.
		proxiedSt, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":            "us-east-1",
				"AWS_ACCESS_KEY_ID":     "k",
				"AWS_SECRET_ACCESS_KEY": "s",
				"AWS_ENDPOINT_URL_S3":   "http://s3.invalid",
				"HTTP_PROXY":            goodProxy.URL,
			}),
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open with LookupEnv proxy: %v", err)
		}
		t.Cleanup(func() { _ = proxiedSt.Close() })
		if err := proxiedSt.Put(t.Context(), marker, []byte("x")); err != nil {
			t.Fatalf("Put via LookupEnv proxy: %v", err)
		}
		if goodProxyHits.Load() != 1 || poisonedHits.Load() != 0 {
			t.Fatalf("proxy hits good=%d poisoned=%d, want good=1 poisoned=0", goodProxyHits.Load(), poisonedHits.Load())
		}

		// IsolateEnv=false IMDS must never use ambient or LookupEnv HTTP_PROXY,
		// even for non-loopback endpoints.
		imdsNoProxySt, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                        "us-east-1",
				"AWS_ENDPOINT_URL_S3":               "http://s3.invalid",
				"AWS_EC2_METADATA_SERVICE_ENDPOINT": "http://imds.invalid",
				"HTTP_PROXY":                        poisonedProxy.URL,
			}),
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open IMDS non-loopback: %v", err)
		}
		t.Cleanup(func() { _ = imdsNoProxySt.Close() })
		if err := imdsNoProxySt.Put(t.Context(), marker, []byte("x")); err == nil {
			t.Fatal("Put unexpectedly succeeded with unreachable IMDS")
		}
		if got := poisonedHits.Load(); got != 0 {
			t.Fatalf("IMDS non-loopback sent %d requests through HTTP_PROXY", got)
		}

		// Direct loopback IMDS endpoint reaches imdsSrv without touching proxy.
		imdsSt, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                        "us-east-1",
				"AWS_ENDPOINT_URL_S3":               "http://s3.invalid",
				"AWS_EC2_METADATA_SERVICE_ENDPOINT": imdsSrv.URL,
				"HTTP_PROXY":                        poisonedProxy.URL,
			}),
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open IMDS: %v", err)
		}
		t.Cleanup(func() { _ = imdsSt.Close() })
		if err := imdsSt.Put(t.Context(), marker, []byte("x")); err == nil {
			t.Fatal("Put unexpectedly succeeded with 404 IMDS")
		}
		if imdsHits.Load() == 0 {
			t.Fatal("expected IMDS request to reach imdsSrv directly")
		}
		if got := poisonedHits.Load(); got != 0 {
			t.Fatalf("IMDS sent %d requests through HTTP_PROXY", got)
		}
	})

	t.Run("proxy_bypasses_loopback_and_star_no_proxy", func(t *testing.T) {
		var proxyHits atomic.Int64
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyHits.Add(1)
			if r.Method == http.MethodPut {
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(proxySrv.Close)

		var directHits atomic.Int64
		directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			directHits.Add(1)
			if r.Method == http.MethodPut {
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(directSrv.Close)

		openWithProxy := func(endpoint, noProxy string) objstore.Store {
			t.Helper()
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":            "us-east-1",
					"AWS_ACCESS_KEY_ID":     "k",
					"AWS_SECRET_ACCESS_KEY": "s",
					"AWS_ENDPOINT_URL_S3":   endpoint,
					"HTTP_PROXY":            proxySrv.URL,
					"NO_PROXY":              noProxy,
				}),
				IsolateEnv: false,
			})
			if err != nil {
				t.Fatalf("Open(%q): %v", endpoint, err)
			}
			t.Cleanup(func() { _ = st.Close() })
			return st
		}

		// 127.0.0.1 bypasses HTTP_PROXY.
		stIP := openWithProxy(directSrv.URL, "")
		if err := stIP.Put(t.Context(), marker, []byte("ip")); err != nil {
			t.Fatalf("Put 127.0.0.1: %v", err)
		}
		if proxyHits.Load() != 0 || directHits.Load() != 1 {
			t.Fatalf("127.0.0.1 hits proxy=%d direct=%d, want 0, 1", proxyHits.Load(), directHits.Load())
		}

		// localhost bypasses HTTP_PROXY.
		localhostURL := strings.Replace(directSrv.URL, "127.0.0.1", "localhost", 1)
		stLocal := openWithProxy(localhostURL, "")
		if err := stLocal.Put(t.Context(), marker, []byte("lh")); err != nil {
			t.Fatalf("Put localhost: %v", err)
		}
		if proxyHits.Load() != 0 || directHits.Load() != 2 {
			t.Fatalf("localhost hits proxy=%d direct=%d, want 0, 2", proxyHits.Load(), directHits.Load())
		}

		// NO_PROXY=*.corp.invalid bypasses HTTP_PROXY for subdomains, not apex.
		stBypass := openWithProxy("http://s3.corp.invalid", "*.corp.invalid")
		if err := stBypass.Put(t.Context(), marker, []byte("np")); err == nil {
			t.Fatal("Put http://s3.corp.invalid unexpectedly succeeded without proxy")
		}
		if proxyHits.Load() != 0 {
			t.Fatalf("NO_PROXY=*.corp.invalid sent http://s3.corp.invalid through proxy (%d hits)", proxyHits.Load())
		}

		// Apex and non-matching hosts use HTTP_PROXY.
		for i, host := range []string{"http://corp.invalid", "http://s3.other.invalid"} {
			stProxied := openWithProxy(host, "*.corp.invalid")
			if err := stProxied.Put(t.Context(), marker, []byte("px")); err != nil {
				t.Fatalf("Put %s via proxy: %v", host, err)
			}
			if got, want := proxyHits.Load(), int64(i+1); got != want {
				t.Fatalf("%s proxy hits = %d, want %d", host, got, want)
			}
		}
	})

	t.Run("profile_only_does_not_read_home_aws_config", func(t *testing.T) {
		runProfileProbe := func(t *testing.T) {
			t.Helper()
			rt := &recordingTransport{
				handler: func(*http.Request, string) (*http.Response, error) {
					t.Fatal("unexpected HTTP request when only AWS_PROFILE is set")
					return nil, errors.New("unexpected")
				},
			}
			for _, env := range []map[string]string{
				{"AWS_PROFILE": "default", "AWS_REGION": "us-east-1", "AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000"},
				{"AWS_PROFILE": "default", "AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000"},
			} {
				_, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
					LookupEnv:  mapLookup(env),
					Transport:  rt,
					IsolateEnv: false,
				})
				if _, ok := errors.AsType[*objstore.ConfigError](err); !ok {
					t.Fatalf("Open(%v) = %v (%T), want *ConfigError without reading $HOME/.aws", env, err, err)
				}
			}
			if len(rt.snapshot()) != 0 {
				t.Fatalf("expected 0 HTTP requests, got %d", len(rt.snapshot()))
			}
		}

		if os.Getenv("OSMIA_OBJSTORE_HOME_PROBE") == "1" {
			runProfileProbe(t)
			return
		}

		poisonedDir := t.TempDir()
		awsDir := filepath.Join(poisonedDir, ".aws")
		if err := os.MkdirAll(awsDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(awsDir, "config"), []byte("[default]\nregion=ap-south-2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(awsDir, "credentials"), []byte("[default]\naws_access_key_id=HOMEKEY\naws_secret_access_key=HOMESECRET\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Re-exec in a fresh process because aws-sdk-go-v2/config caches
		// DefaultSharedConfigFiles and DefaultSharedCredentialsFiles at init.
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestS3IsolatesAmbientProxyAndProfileHome/profile_only_does_not_read_home_aws_config$", "-test.count=1")
		var childEnv []string
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "HOME=") || strings.HasPrefix(kv, "USERPROFILE=") || strings.HasPrefix(kv, "AWS_") {
				continue
			}
			childEnv = append(childEnv, kv)
		}
		childEnv = append(childEnv,
			"HOME="+poisonedDir,
			"USERPROFILE="+poisonedDir,
			"OSMIA_OBJSTORE_HOME_PROBE=1",
		)
		cmd.Env = childEnv
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("child HOME probe failed: %v\n%s", err, out)
		}
	})
}
