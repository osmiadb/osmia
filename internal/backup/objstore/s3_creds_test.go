package objstore_test

import (
	"crypto/sha1"
	"encoding/hex"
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

func TestS3CredentialChainFromLookupEnv(t *testing.T) {
	const (
		containerCredJSON = `{"AccessKeyId":"CONTKEY","SecretAccessKey":"CONTSECRET","Token":"CONTTOK","Expiration":"2099-01-01T00:00:00Z"}`
		stsWebIDXML       = `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>WEBIDKEY</AccessKeyId><SecretAccessKey>WEBIDSECRET</SecretAccessKey><SessionToken>WEBIDTOK</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`
		stsAssumeRoleXML  = `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>ROLEKEY</AccessKeyId><SecretAccessKey>ROLESECRET</SecretAccessKey><SessionToken>ROLETOK</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`
		ssoRoleCredJSON   = `{"roleCredentials":{"accessKeyId":"SSOKEY","secretAccessKey":"SSOSECRET","sessionToken":"SSOTOK","expiration":4070908800000}}`
	)
	marker := backupfmt.MarkerKey()

	t.Setenv("AWS_EC2_METADATA_DISABLED", "false")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:1/ambient")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "ambient-token")

	t.Run("container_full_uri_and_token", func(t *testing.T) {
		rt := &recordingTransport{
			handler: func(r *http.Request, _ string) (*http.Response, error) {
				if r.URL.Host == "127.0.0.1:4567" {
					return jsonResponse(http.StatusOK, containerCredJSON), nil
				}
				if r.Method == http.MethodPut {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                         "us-east-1",
				"AWS_ENDPOINT_URL_S3":                "http://127.0.0.1:9000",
				"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://127.0.0.1:4567/v1/credentials",
				"AWS_CONTAINER_AUTHORIZATION_TOKEN":  "pod-auth-token",
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 2 {
			t.Fatalf("got %d requests, want 2: %+v", len(reqs), reqs)
		}
		if reqs[0].url != "http://127.0.0.1:4567/v1/credentials" || reqs[0].header.Get("Authorization") != "pod-auth-token" {
			t.Fatalf("container req = %+v, want full URI with Authorization pod-auth-token", reqs[0])
		}
		if !strings.Contains(reqs[1].header.Get("Authorization"), "CONTKEY") {
			t.Fatalf("S3 Authorization = %q, want CONTKEY", reqs[1].header.Get("Authorization"))
		}
	})

	t.Run("container_relative_uri_and_token_file", func(t *testing.T) {
		tokPath := filepath.Join(t.TempDir(), "pod-token")
		if err := os.WriteFile(tokPath, []byte("file-auth-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		rt := &recordingTransport{
			handler: func(r *http.Request, _ string) (*http.Response, error) {
				if r.URL.Host == "169.254.170.2" {
					return jsonResponse(http.StatusOK, containerCredJSON), nil
				}
				if r.Method == http.MethodPut {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                             "us-east-1",
				"AWS_ENDPOINT_URL_S3":                    "http://127.0.0.1:9000",
				"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/v2/credentials/pod-id",
				"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": tokPath,
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 2 {
			t.Fatalf("got %d requests, want 2", len(reqs))
		}
		if reqs[0].url != "http://169.254.170.2/v2/credentials/pod-id" || reqs[0].header.Get("Authorization") != "file-auth-token" {
			t.Fatalf("container req = %+v, want ECS relative URI with file-auth-token", reqs[0])
		}
		if !strings.Contains(reqs[1].header.Get("Authorization"), "CONTKEY") {
			t.Fatalf("S3 Authorization = %q, want CONTKEY", reqs[1].header.Get("Authorization"))
		}
	})

	t.Run("web_identity_irsa_contacts_sts_not_imds", func(t *testing.T) {
		jwtPath := filepath.Join(t.TempDir(), "jwt")
		if err := os.WriteFile(jwtPath, []byte("fake.jwt.token"), 0o600); err != nil {
			t.Fatal(err)
		}
		rt := &recordingTransport{
			handler: func(r *http.Request, _ string) (*http.Response, error) {
				if strings.HasPrefix(r.URL.Host, "sts.") {
					return xmlResponse(http.StatusOK, stsWebIDXML), nil
				}
				if r.Method == http.MethodPut {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                  "us-west-2",
				"AWS_ENDPOINT_URL_S3":         "http://127.0.0.1:9000",
				"AWS_WEB_IDENTITY_TOKEN_FILE": jwtPath,
				"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/irsa-role",
				"AWS_ROLE_SESSION_NAME":       "osmia-irsa",
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 2 {
			t.Fatalf("got %d requests, want 2", len(reqs))
		}
		if !strings.HasPrefix(reqs[0].host, "sts.") || !strings.Contains(reqs[0].body, "Action=AssumeRoleWithWebIdentity") || !strings.Contains(reqs[0].body, "WebIdentityToken=fake.jwt.token") || !strings.Contains(reqs[0].body, "RoleSessionName=osmia-irsa") {
			t.Fatalf("STS req = %+v, want AssumeRoleWithWebIdentity", reqs[0])
		}
		if !strings.Contains(reqs[1].header.Get("Authorization"), "WEBIDKEY") {
			t.Fatalf("S3 Authorization = %q, want WEBIDKEY", reqs[1].header.Get("Authorization"))
		}
	})

	t.Run("shared_profile_role_arn_source_profile", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := filepath.Join(dir, "config")
		credPath := filepath.Join(dir, "credentials")
		if err := os.WriteFile(cfgPath, []byte("[default]\nregion=eu-west-1\nrole_arn=arn:aws:iam::123456789012:role/assumed\nsource_profile=base\nrole_session_name=osmia-role\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(credPath, []byte("[base]\naws_access_key_id=BASEKEY\naws_secret_access_key=BASESECRET\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		rt := &recordingTransport{
			handler: func(r *http.Request, _ string) (*http.Response, error) {
				if strings.HasPrefix(r.URL.Host, "sts.") {
					return xmlResponse(http.StatusOK, stsAssumeRoleXML), nil
				}
				if r.Method == http.MethodPut {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_ENDPOINT_URL_S3":         "http://127.0.0.1:9000",
				"AWS_CONFIG_FILE":             cfgPath,
				"AWS_SHARED_CREDENTIALS_FILE": credPath,
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 2 {
			t.Fatalf("got %d requests, want 2", len(reqs))
		}
		if !strings.HasPrefix(reqs[0].host, "sts.") || !strings.Contains(reqs[0].body, "Action=AssumeRole") || !strings.Contains(reqs[0].header.Get("Authorization"), "BASEKEY") {
			t.Fatalf("STS req = %+v, want AssumeRole signed with BASEKEY", reqs[0])
		}
		if !strings.Contains(reqs[1].header.Get("Authorization"), "ROLEKEY") {
			t.Fatalf("S3 Authorization = %q, want ROLEKEY", reqs[1].header.Get("Authorization"))
		}
	})

	t.Run("container_http_no_proxy_without_custom_transport", func(t *testing.T) {
		var goodProxyHits atomic.Int64
		goodProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			goodProxyHits.Add(1)
			if r.Method == http.MethodPut && strings.Contains(r.Header.Get("Authorization"), "CONTKEY") {
				w.Header().Set("ETag", `"e1"`)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusForbidden)
		}))
		t.Cleanup(goodProxy.Close)

		var containerHits atomic.Int64
		containerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			containerHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, containerCredJSON)
		}))
		t.Cleanup(containerSrv.Close)

		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                         "us-east-1",
				"AWS_ENDPOINT_URL_S3":                "http://s3.invalid",
				"AWS_CONTAINER_CREDENTIALS_FULL_URI": containerSrv.URL + "/creds",
				"HTTP_PROXY":                         goodProxy.URL,
				"NO_PROXY":                           "",
			}),
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if containerHits.Load() != 1 || goodProxyHits.Load() != 1 {
			t.Fatalf("hits container=%d goodProxy=%d, want 1, 1", containerHits.Load(), goodProxyHits.Load())
		}
	})

	t.Run("precedence_and_lone_role_arn", func(t *testing.T) {
		dir := t.TempDir()
		jwtPath := filepath.Join(dir, "jwt")
		if err := os.WriteFile(jwtPath, []byte("fake.jwt.token"), 0o600); err != nil {
			t.Fatal(err)
		}
		writeFile := func(name, content string) string {
			p := filepath.Join(dir, name)
			if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			return p
		}
		profileKeysCfg := writeFile("profile-keys.ini", "[profile alt]\nregion=eu-west-1\n")
		profileKeysCreds := writeFile("profile-keys.creds", "[default]\naws_access_key_id=DEFKEY\naws_secret_access_key=DEFSECRET\n[alt]\naws_access_key_id=ALTKEY\naws_secret_access_key=ALTSECRET\n")
		regionOnlyCfg := writeFile("region-only.ini", "[profile alt]\nregion=ap-northeast-1\n")

		t.Run("lone_role_arn_uses_default_profile_keys", func(t *testing.T) {
			rt := &recordingTransport{
				handler: func(r *http.Request, _ string) (*http.Response, error) {
					if r.Method == http.MethodPut {
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
				},
			}
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":                  "us-east-1",
					"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/ignored",
					"AWS_SHARED_CREDENTIALS_FILE": profileKeysCreds,
					"AWS_ENDPOINT_URL_S3":         "http://127.0.0.1:9000",
				}),
				Transport:  rt,
				IsolateEnv: false,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reqs := rt.snapshot()
			assertNoIMDSRequests(t, reqs)
			if len(reqs) != 1 || !strings.Contains(reqs[0].header.Get("Authorization"), "DEFKEY") {
				t.Fatalf("requests = %+v, want 1 S3 Put signed with DEFKEY", reqs)
			}
		})

		t.Run("env_keys_beat_aws_profile_with_different_keys", func(t *testing.T) {
			rt := &recordingTransport{
				handler: func(r *http.Request, _ string) (*http.Response, error) {
					if r.Method == http.MethodPut {
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
				},
			}
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":                  "us-east-1",
					"AWS_ACCESS_KEY_ID":           "ENVKEY",
					"AWS_SECRET_ACCESS_KEY":       "ENVSECRET",
					"AWS_PROFILE":                 "alt",
					"AWS_CONFIG_FILE":             profileKeysCfg,
					"AWS_SHARED_CREDENTIALS_FILE": profileKeysCreds,
					"AWS_ENDPOINT_URL_S3":         "http://127.0.0.1:9000",
				}),
				Transport:  rt,
				IsolateEnv: false,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reqs := rt.snapshot()
			assertNoIMDSRequests(t, reqs)
			if len(reqs) != 1 || !strings.Contains(reqs[0].header.Get("Authorization"), "ENVKEY") {
				t.Fatalf("requests = %+v, want 1 S3 Put signed with ENVKEY", reqs)
			}
		})

		t.Run("env_keys_beat_region_only_aws_profile", func(t *testing.T) {
			rt := &recordingTransport{
				handler: func(r *http.Request, _ string) (*http.Response, error) {
					if r.Method == http.MethodPut {
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
				},
			}
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_ACCESS_KEY_ID":     "ENVKEY",
					"AWS_SECRET_ACCESS_KEY": "ENVSECRET",
					"AWS_PROFILE":           "alt",
					"AWS_CONFIG_FILE":       regionOnlyCfg,
					"AWS_ENDPOINT_URL_S3":   "http://127.0.0.1:9000",
				}),
				Transport:  rt,
				IsolateEnv: false,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reqs := rt.snapshot()
			assertNoIMDSRequests(t, reqs)
			auth := reqs[0].header.Get("Authorization")
			if len(reqs) != 1 || !strings.Contains(auth, "ENVKEY") || !strings.Contains(auth, "ap-northeast-1") {
				t.Fatalf("requests = %+v, want 1 S3 Put signed with ENVKEY in ap-northeast-1", reqs)
			}
		})

		t.Run("irsa_beats_region_only_aws_profile", func(t *testing.T) {
			rt := &recordingTransport{
				handler: func(r *http.Request, _ string) (*http.Response, error) {
					if strings.HasPrefix(r.URL.Host, "sts.") {
						return xmlResponse(http.StatusOK, stsWebIDXML), nil
					}
					if r.Method == http.MethodPut {
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
				},
			}
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_PROFILE":                 "alt",
					"AWS_CONFIG_FILE":             regionOnlyCfg,
					"AWS_WEB_IDENTITY_TOKEN_FILE": jwtPath,
					"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/irsa-role",
					"AWS_ENDPOINT_URL_S3":         "http://127.0.0.1:9000",
				}),
				Transport:  rt,
				IsolateEnv: false,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reqs := rt.snapshot()
			assertNoIMDSRequests(t, reqs)
			if len(reqs) != 2 || !strings.HasPrefix(reqs[0].host, "sts.") || !strings.Contains(reqs[1].header.Get("Authorization"), "WEBIDKEY") {
				t.Fatalf("requests = %+v, want STS web identity then S3 Put signed with WEBIDKEY", reqs)
			}
		})

		t.Run("loaded_named_aws_profile", func(t *testing.T) {
			rt := &recordingTransport{
				handler: func(r *http.Request, _ string) (*http.Response, error) {
					if r.Method == http.MethodPut {
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
					}
					return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
				},
			}
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_PROFILE":                 "alt",
					"AWS_CONFIG_FILE":             profileKeysCfg,
					"AWS_SHARED_CREDENTIALS_FILE": profileKeysCreds,
					"AWS_ENDPOINT_URL_S3":         "http://127.0.0.1:9000",
				}),
				Transport:  rt,
				IsolateEnv: false,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reqs := rt.snapshot()
			assertNoIMDSRequests(t, reqs)
			auth := reqs[0].header.Get("Authorization")
			if len(reqs) != 1 || !strings.Contains(auth, "ALTKEY") || !strings.Contains(auth, "eu-west-1") {
				t.Fatalf("requests = %+v, want 1 S3 Put signed with ALTKEY in eu-west-1", reqs)
			}
		})
	})

	t.Run("credential_source_success", func(t *testing.T) {
		const imdsCredJSON = `{"Code":"Success","AccessKeyId":"IMDSKEY","SecretAccessKey":"IMDSSECRET","Token":"IMDSTOK","Expiration":"2099-01-01T00:00:00Z"}`
		cases := []struct {
			name        string
			source      string
			extraEnv    map[string]string
			wantSTSKey  string
			wantNoIMDS  bool
			handleExtra func(*http.Request) (*http.Response, bool)
		}{
			{
				name:   "Ec2InstanceMetadata",
				source: "Ec2InstanceMetadata",
				extraEnv: map[string]string{
					"AWS_EC2_METADATA_SERVICE_ENDPOINT": "http://169.254.169.254",
				},
				wantSTSKey: "IMDSKEY",
				handleExtra: func(r *http.Request) (*http.Response, bool) {
					if r.URL.Host != "169.254.169.254" {
						return nil, false
					}
					switch r.URL.Path {
					case "/latest/api/token":
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("imds-tok"))}, true
					case "/latest/meta-data/iam/security-credentials/":
						return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("my-role"))}, true
					case "/latest/meta-data/iam/security-credentials/my-role":
						return jsonResponse(http.StatusOK, imdsCredJSON), true
					default:
						return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, true
					}
				},
			},
			{
				name:   "EcsContainer",
				source: "EcsContainer",
				extraEnv: map[string]string{
					"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/v2/credentials/pod",
				},
				wantSTSKey: "CONTKEY",
				wantNoIMDS: true,
				handleExtra: func(r *http.Request) (*http.Response, bool) {
					if r.URL.Host == "169.254.170.2" {
						return jsonResponse(http.StatusOK, containerCredJSON), true
					}
					return nil, false
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cfgPath := filepath.Join(t.TempDir(), "config")
				cfg := "[default]\nregion=us-east-1\nrole_arn=arn:aws:iam::123456789012:role/assumed\ncredential_source=" + tc.source + "\n"
				if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
					t.Fatal(err)
				}
				var sawSTS, sawS3 bool
				rt := &recordingTransport{
					handler: func(r *http.Request, _ string) (*http.Response, error) {
						if tc.handleExtra != nil {
							if resp, ok := tc.handleExtra(r); ok {
								return resp, nil
							}
						}
						if strings.HasPrefix(r.URL.Host, "sts.") {
							sawSTS = true
							if !strings.Contains(r.Header.Get("Authorization"), tc.wantSTSKey) {
								t.Errorf("STS Authorization = %q, want %s", r.Header.Get("Authorization"), tc.wantSTSKey)
							}
							return xmlResponse(http.StatusOK, stsAssumeRoleXML), nil
						}
						if r.Method == http.MethodPut {
							sawS3 = true
							if !strings.Contains(r.Header.Get("Authorization"), "ROLEKEY") {
								t.Errorf("S3 Authorization = %q, want ROLEKEY", r.Header.Get("Authorization"))
							}
							return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
						}
						return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
					},
				}
				env := map[string]string{
					"AWS_CONFIG_FILE":     cfgPath,
					"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000",
				}
				for k, v := range tc.extraEnv {
					env[k] = v
				}
				st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
					LookupEnv:  mapLookup(env),
					Transport:  rt,
					IsolateEnv: false,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				t.Cleanup(func() { _ = st.Close() })
				if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
					t.Fatalf("Put: %v", err)
				}
				if tc.wantNoIMDS {
					assertNoIMDSRequests(t, rt.snapshot())
				}
				if !sawSTS || !sawS3 {
					t.Fatalf("sawSTS=%t sawS3=%t, want true, true", sawSTS, sawS3)
				}
			})
		}
	})

	t.Run("shared_profile_sso_session_uses_lookup_home", func(t *testing.T) {
		lookupHome := t.TempDir()
		ambientHome := t.TempDir()
		t.Setenv("HOME", ambientHome)

		const (
			sessionName = "corp"
			startURL    = "https://corp.awsapps.com/start"
		)
		sum := sha1.Sum([]byte(sessionName))
		cacheDir := filepath.Join(lookupHome, ".aws", "sso", "cache")
		if err := os.MkdirAll(cacheDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cacheDir, hex.EncodeToString(sum[:])+".json"), []byte(`{"accessToken":"sso-sess-access","expiresAt":"2099-01-01T00:00:00Z"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgPath := filepath.Join(lookupHome, "config")
		cfg := "[sso-session " + sessionName + "]\nsso_start_url=" + startURL + "\nsso_region=us-east-1\n[default]\nregion=us-east-1\nsso_session=" + sessionName + "\nsso_account_id=123456789012\nsso_role_name=Admin\n"
		if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}
		rt := &recordingTransport{
			handler: func(r *http.Request, _ string) (*http.Response, error) {
				if strings.HasPrefix(r.URL.Host, "portal.sso.") {
					if r.Header.Get("X-Amz-Sso_bearer_token") != "sso-sess-access" {
						t.Errorf("SSO bearer token = %q, want sso-sess-access", r.Header.Get("X-Amz-Sso_bearer_token"))
					}
					return jsonResponse(http.StatusOK, ssoRoleCredJSON), nil
				}
				if r.Method == http.MethodPut {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"HOME":                lookupHome,
				"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000",
				"AWS_CONFIG_FILE":     cfgPath,
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 2 || !strings.HasPrefix(reqs[0].host, "portal.sso.") || !strings.Contains(reqs[1].header.Get("Authorization"), "SSOKEY") {
			t.Fatalf("SSO session requests = %+v, want portal.sso then S3 signed with SSOKEY", reqs)
		}
	})

	t.Run("shared_profile_sso_uses_lookup_home", func(t *testing.T) {
		lookupHome := t.TempDir()
		ambientHome := t.TempDir()
		t.Setenv("HOME", ambientHome)

		const startURL = "https://example.awsapps.com/start"
		sum := sha1.Sum([]byte(startURL))
		cacheDir := filepath.Join(lookupHome, ".aws", "sso", "cache")
		if err := os.MkdirAll(cacheDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cacheDir, hex.EncodeToString(sum[:])+".json"), []byte(`{"accessToken":"sso-access","expiresAt":"2099-01-01T00:00:00Z"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgPath := filepath.Join(lookupHome, "config")
		if err := os.WriteFile(cfgPath, []byte("[default]\nregion=us-east-1\nsso_start_url="+startURL+"\nsso_region=us-east-1\nsso_account_id=123456789012\nsso_role_name=Admin\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		rt := &recordingTransport{
			handler: func(r *http.Request, _ string) (*http.Response, error) {
				if strings.HasPrefix(r.URL.Host, "portal.sso.") {
					return jsonResponse(http.StatusOK, ssoRoleCredJSON), nil
				}
				if r.Method == http.MethodPut {
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"ETag": {`"e1"`}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"HOME":                lookupHome,
				"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000",
				"AWS_CONFIG_FILE":     cfgPath,
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("ok")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 2 || !strings.HasPrefix(reqs[0].host, "portal.sso.") || !strings.Contains(reqs[1].header.Get("Authorization"), "SSOKEY") {
			t.Fatalf("SSO requests = %+v, want portal.sso then S3 signed with SSOKEY", reqs)
		}
	})

	t.Run("ec2_metadata_disabled_true_makes_zero_imds_requests", func(t *testing.T) {
		rt := &recordingTransport{
			handler: func(*http.Request, string) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			},
		}
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":                "us-east-1",
				"AWS_ENDPOINT_URL_S3":       "http://127.0.0.1:9000",
				"AWS_EC2_METADATA_DISABLED": "true",
			}),
			Transport:  rt,
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), marker, []byte("x")); err == nil {
			t.Fatal("Put unexpectedly succeeded with AWS_EC2_METADATA_DISABLED=true")
		}
		reqs := rt.snapshot()
		assertNoIMDSRequests(t, reqs)
		if len(reqs) != 0 {
			t.Fatalf("got %d requests with IMDS disabled, want 0", len(reqs))
		}
	})

	t.Run("invalid_sources_return_config_error_no_imds", func(t *testing.T) {
		dir := t.TempDir()
		validToken := filepath.Join(dir, "jwt")
		if err := os.WriteFile(validToken, []byte("tok"), 0o600); err != nil {
			t.Fatal(err)
		}
		writeCfg := func(name, content string) string {
			p := filepath.Join(dir, name)
			if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			return p
		}
		cases := []struct {
			name string
			env  map[string]string
		}{
			{"web_id_missing_role", map[string]string{"AWS_REGION": "us-east-1", "AWS_WEB_IDENTITY_TOKEN_FILE": validToken}},
			{"web_id_missing_file", map[string]string{"AWS_REGION": "us-east-1", "AWS_WEB_IDENTITY_TOKEN_FILE": filepath.Join(dir, "missing"), "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/r"}},
			{"container_disallowed_http_host", map[string]string{"AWS_REGION": "us-east-1", "AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://192.0.2.1/creds"}},
			{"container_bad_scheme", map[string]string{"AWS_REGION": "us-east-1", "AWS_CONTAINER_CREDENTIALS_FULL_URI": "ftp://127.0.0.1/creds"}},
			{"container_relative_no_slash", map[string]string{"AWS_REGION": "us-east-1", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "v2/creds"}},
			{"container_token_newline", map[string]string{"AWS_REGION": "us-east-1", "AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://127.0.0.1:4567/creds", "AWS_CONTAINER_AUTHORIZATION_TOKEN": "bad\ntok"}},
			{"container_token_file_missing", map[string]string{"AWS_REGION": "us-east-1", "AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://127.0.0.1:4567/creds", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": filepath.Join(dir, "missing-tok")}},
			{"imds_disabled_invalid", map[string]string{"AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "maybe"}},
			{"imds_mode_invalid", map[string]string{"AWS_REGION": "us-east-1", "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE": "IPv9"}},
			{"imds_endpoint_invalid", map[string]string{"AWS_REGION": "us-east-1", "AWS_EC2_METADATA_SERVICE_ENDPOINT": "ftp://169.254.169.254"}},
			{"profile_role_without_source", map[string]string{"AWS_CONFIG_FILE": writeCfg("role-only.ini", "[default]\nregion=us-east-1\nrole_arn=arn:aws:iam::123456789012:role/r\n")}},
			{"profile_bad_cred_source", map[string]string{"AWS_CONFIG_FILE": writeCfg("bad-src.ini", "[default]\nregion=us-east-1\nrole_arn=arn:aws:iam::123456789012:role/r\ncredential_source=Unknown\n")}},
			{"profile_ecs_without_uri", map[string]string{"AWS_CONFIG_FILE": writeCfg("ecs-no-uri.ini", "[default]\nregion=us-east-1\nrole_arn=arn:aws:iam::123456789012:role/r\ncredential_source=EcsContainer\n")}},
			{"profile_sso_incomplete", map[string]string{"HOME": dir, "AWS_CONFIG_FILE": writeCfg("sso-inc.ini", "[default]\nregion=us-east-1\nsso_start_url=https://example.awsapps.com/start\n")}},
			{"profile_sso_session_incomplete", map[string]string{"HOME": dir, "AWS_CONFIG_FILE": writeCfg("sso-sess-inc.ini", "[sso-session corp]\nsso_region=us-east-1\n[default]\nregion=us-east-1\nsso_session=corp\nsso_account_id=123456789012\nsso_role_name=Admin\n")}},
			{"profile_sso_session_missing_account", map[string]string{"HOME": dir, "AWS_CONFIG_FILE": writeCfg("sso-sess-noacct.ini", "[sso-session corp]\nsso_region=us-east-1\nsso_start_url=https://corp.awsapps.com/start\n[default]\nregion=us-east-1\nsso_session=corp\n")}},
			{"profile_sso_session_region_mismatch", map[string]string{"HOME": dir, "AWS_CONFIG_FILE": writeCfg("sso-sess-reg.ini", "[sso-session corp]\nsso_region=us-east-1\nsso_start_url=https://corp.awsapps.com/start\n[default]\nregion=us-east-1\nsso_session=corp\nsso_region=eu-west-1\nsso_account_id=123456789012\nsso_role_name=Admin\n")}},
			{"profile_sso_session_url_mismatch", map[string]string{"HOME": dir, "AWS_CONFIG_FILE": writeCfg("sso-sess-url.ini", "[sso-session corp]\nsso_region=us-east-1\nsso_start_url=https://corp.awsapps.com/start\n[default]\nregion=us-east-1\nsso_session=corp\nsso_start_url=https://other.awsapps.com/start\nsso_account_id=123456789012\nsso_role_name=Admin\n")}},
			{"profile_sso_missing_home", map[string]string{"AWS_CONFIG_FILE": writeCfg("sso-no-home.ini", "[default]\nregion=us-east-1\nsso_start_url=https://example.awsapps.com/start\nsso_region=us-east-1\nsso_account_id=123456789012\nsso_role_name=Admin\n")}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rt := &recordingTransport{
					handler: func(*http.Request, string) (*http.Response, error) {
						t.Fatal("unexpected HTTP request on invalid credential source")
						return nil, errors.New("unexpected")
					},
				}
				tc.env["AWS_ENDPOINT_URL_S3"] = "http://127.0.0.1:9000"
				_, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
					LookupEnv:  mapLookup(tc.env),
					Transport:  rt,
					IsolateEnv: false,
				})
				if _, ok := errors.AsType[*objstore.ConfigError](err); !ok {
					t.Fatalf("%s Open err = %v (%T), want *ConfigError", tc.name, err, err)
				}
				assertNoIMDSRequests(t, rt.snapshot())
			})
		}
	})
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

		// NO_PROXY=*.corp.invalid bypasses HTTP_PROXY for subdomains and apex.
		for _, host := range []string{"http://s3.corp.invalid", "http://corp.invalid"} {
			stBypass := openWithProxy(host, "*.corp.invalid")
			if err := stBypass.Put(t.Context(), marker, []byte("np")); err == nil {
				t.Fatalf("Put %s unexpectedly succeeded without proxy", host)
			}
			if proxyHits.Load() != 0 {
				t.Fatalf("NO_PROXY=*.corp.invalid sent %s through proxy (%d hits)", host, proxyHits.Load())
			}
		}

		// Non-matching host uses HTTP_PROXY.
		stProxied := openWithProxy("http://s3.other.invalid", "*.corp.invalid")
		if err := stProxied.Put(t.Context(), marker, []byte("px")); err != nil {
			t.Fatalf("Put non-matching host via proxy: %v", err)
		}
		if proxyHits.Load() != 1 {
			t.Fatalf("non-matching host proxy hits = %d, want 1", proxyHits.Load())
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
