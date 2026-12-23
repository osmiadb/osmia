package objstore

import (
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestValidateSinglePutSize(t *testing.T) {
	key := backupfmt.MarkerKey()
	if err := validateSinglePutSize(OpPut, key, MaxSinglePutBytes); err != nil {
		t.Fatalf("validateSinglePutSize(MaxSinglePutBytes) = %v, want nil", err)
	}
	err := validateSinglePutSize(OpPutExclusive, key, MaxSinglePutBytes+1)
	se, ok := errors.AsType[*StoreError](err)
	if !ok || se.Op != OpPutExclusive {
		t.Fatalf("validateSinglePutSize(MaxSinglePutBytes+1) = %v (%T), want *StoreError with OpPutExclusive", err, err)
	}
}

func TestFileStoreSyncedDirsBoundedAndEvictsDescendants(t *testing.T) {
	base := vfs.NewMem()
	if err := vfs.MkdirAll(base, "/backup"); err != nil {
		t.Fatal(err)
	}
	fs, err := openFile(base, "/backup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })

	ctx := t.Context()
	for i := range 50 {
		key, err := backupfmt.BaseManifestKey("meta", logentry.LSN(i+1), 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := fs.Put(ctx, key, []byte("manifest")); err != nil {
			t.Fatalf("Put(%s): %v", key.String(), err)
		}
		got, err := fs.Get(ctx, key)
		if err != nil || string(got) != "manifest" {
			t.Fatalf("Get(%s) = %q, %v; want manifest", key.String(), got, err)
		}
	}

	walKey, err := backupfmt.WalSegmentKey("meta", 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Put(ctx, walKey, []byte("wal")); err != nil {
		t.Fatalf("Put(%s): %v", walKey.String(), err)
	}
	blobKey, err := backupfmt.ObjectBlobKey("meta", sha256.Sum256([]byte("blob")))
	if err != nil {
		t.Fatal(err)
	}
	up, err := fs.StartMultipart(ctx, blobKey, 10<<20)
	if err != nil {
		t.Fatalf("StartMultipart: %v", err)
	}
	p1, err := fs.UploadPart(ctx, up, 1, []byte("part"))
	if err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	if err := fs.CompleteMultipart(ctx, up, []CompletedPart{p1}); err != nil {
		t.Fatalf("CompleteMultipart: %v", err)
	}

	wantDirs := map[string]struct{}{
		".tmp":                {},
		"shards":              {},
		"shards/meta":         {},
		"shards/meta/bases":   {},
		"shards/meta/wal":     {},
		"shards/meta/objects": {},
	}
	fs.dirMu.Lock()
	if len(fs.syncedDirs) != len(wantDirs) {
		fs.dirMu.Unlock()
		t.Fatalf("syncedDirs = %v (len=%d), want %v", fs.syncedDirs, len(fs.syncedDirs), wantDirs)
	}
	for dir := range fs.syncedDirs {
		if _, ok := wantDirs[dir]; !ok {
			fs.dirMu.Unlock()
			t.Fatalf("unexpected unbounded entry %q in syncedDirs", dir)
		}
	}
	fs.dirMu.Unlock()

	// Removing shards/ and writing only an object key must recreate shards/
	// and evict removed descendants (bases, wal) from syncedDirs.
	if err := vfs.RemoveAll(base, "/backup/shards"); err != nil {
		t.Fatal(err)
	}
	if err := fs.Put(ctx, blobKey, []byte("after-clear")); err != nil {
		t.Fatalf("Put after RemoveAll(shards): %v", err)
	}
	got, err := fs.Get(ctx, blobKey)
	if err != nil || string(got) != "after-clear" {
		t.Fatalf("Get after RemoveAll(shards) = %q, %v; want after-clear", got, err)
	}
	fs.dirMu.Lock()
	_, hasBases := fs.syncedDirs["shards/meta/bases"]
	_, hasWal := fs.syncedDirs["shards/meta/wal"]
	_, hasObjects := fs.syncedDirs["shards/meta/objects"]
	fs.dirMu.Unlock()
	if hasBases || hasWal || !hasObjects {
		t.Fatalf("syncedDirs after shards removal: hasBases=%t hasWal=%t hasObjects=%t; want false, false, true", hasBases, hasWal, hasObjects)
	}
}

func TestProxyFuncFromLookupNoProxyAndLoopback(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		rawURL  string
		want    string
		wantErr bool
	}{
		{
			name:   "no_proxy_env_set",
			env:    map[string]string{},
			rawURL: "http://s3.example.com/",
			want:   "",
		},
		{
			name:   "req_nil_url",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128"},
			rawURL: "",
			want:   "",
		},
		{
			name:   "loopback_localhost_mixed_case",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128"},
			rawURL: "http://LocalHost:9000/",
			want:   "",
		},
		{
			name:   "loopback_ipv4",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128"},
			rawURL: "http://127.0.0.2:9000/",
			want:   "",
		},
		{
			name:   "loopback_ipv6",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128"},
			rawURL: "http://[::1]:9000/",
			want:   "",
		},
		{
			name:   "loopback_ipv4_mapped_ipv6",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128"},
			rawURL: "http://[::ffff:127.0.0.1]:9000/",
			want:   "",
		},
		{
			name:   "wildcard_star",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": " * "},
			rawURL: "http://s3.example.com/",
			want:   "",
		},
		{
			name:   "cidr_match",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "10.0.0.0/8"},
			rawURL: "http://10.1.2.3:9000/",
			want:   "",
		},
		{
			name:   "cidr_miss_non_ip",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "10.0.0.0/8"},
			rawURL: "http://s3.example.com/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "exact_ip_with_matching_port",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "192.0.2.1:9000"},
			rawURL: "http://192.0.2.1:9000/",
			want:   "",
		},
		{
			name:   "exact_ip_with_different_port",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "192.0.2.1:9000"},
			rawURL: "http://192.0.2.1:8080/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "exact_ipv6_with_default_https_port",
			env:    map[string]string{"HTTPS_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "[2001:db8::1]:443"},
			rawURL: "https://[2001:db8::1]/",
			want:   "",
		},
		{
			name:   "star_dot_domain_matches_subdomain",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "no_proxy": " , :8080, *.corp.invalid"},
			rawURL: "http://a.corp.invalid/",
			want:   "",
		},
		{
			name:   "star_dot_domain_does_not_match_apex",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "*.corp.invalid"},
			rawURL: "http://corp.invalid/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "star_dot_domain_matches_leading_dot",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "*.corp.invalid"},
			rawURL: "http://.corp.invalid/",
			want:   "",
		},
		{
			name:   "star_dot_domain_rejects_suffix_collision",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "*.corp.invalid"},
			rawURL: "http://notcorp.invalid/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "dot_domain_default_http_port",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": ".corp.invalid:80"},
			rawURL: "http://s3.corp.invalid/",
			want:   "",
		},
		{
			name:   "dot_domain_does_not_match_apex",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": ".corp.invalid"},
			rawURL: "http://corp.invalid/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "bare_domain_matches_apex",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "corp.invalid"},
			rawURL: "http://corp.invalid/",
			want:   "",
		},
		{
			name:   "bare_domain_matches_subdomain",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "corp.invalid"},
			rawURL: "http://a.corp.invalid/",
			want:   "",
		},
		{
			name:   "bare_dot_ignored",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "."},
			rawURL: "http://s3.corp.invalid/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "bare_star_dot_ignored",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128", "NO_PROXY": "*."},
			rawURL: "http://s3.corp.invalid/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "proxy_without_scheme_defaults_http",
			env:    map[string]string{"HTTP_PROXY": "proxy.invalid:3128"},
			rawURL: "http://s3.example.com/",
			want:   "http://proxy.invalid:3128",
		},
		{
			name:   "non_http_scheme_unproxied",
			env:    map[string]string{"HTTP_PROXY": "http://proxy.invalid:3128"},
			rawURL: "ftp://s3.example.com/",
			want:   "",
		},
		{
			name:   "socks5_https_proxy",
			env:    map[string]string{"HTTPS_PROXY": "socks5://proxy.invalid:1080"},
			rawURL: "https://s3.example.com/",
			want:   "socks5://proxy.invalid:1080",
		},
		{
			name:    "invalid_proxy_url",
			env:     map[string]string{"HTTP_PROXY": "http://"},
			wantErr: true,
		},
		{
			name:    "unsupported_proxy_scheme",
			env:     map[string]string{"HTTPS_PROXY": "ftp://proxy.invalid:21"},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lookup := func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			}
			fn, err := proxyFuncFromLookup(lookup)
			if tc.wantErr {
				if _, ok := errors.AsType[*ConfigError](err); !ok {
					t.Fatalf("proxyFuncFromLookup err = %v (%T), want *ConfigError", err, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("proxyFuncFromLookup: %v", err)
			}
			if fn == nil {
				if tc.want != "" {
					t.Fatalf("proxyFunc = nil, want %q", tc.want)
				}
				return
			}
			req := &http.Request{}
			if tc.rawURL != "" {
				u, err := url.Parse(tc.rawURL)
				if err != nil {
					t.Fatal(err)
				}
				req.URL = u
			}
			gotURL, err := fn(req)
			if err != nil {
				t.Fatalf("proxyFunc(%q): %v", tc.rawURL, err)
			}
			got := ""
			if gotURL != nil {
				got = gotURL.String()
			}
			if got != tc.want {
				t.Fatalf("proxyFunc(%q) = %q, want %q", tc.rawURL, got, tc.want)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestS3CheckRedirectStripsSensitiveHeaders(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var seen []struct {
				url    string
				header http.Header
			}
			rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				seen = append(seen, struct {
					url    string
					header http.Header
				}{url: r.URL.String(), header: r.Header.Clone()})
				switch r.URL.String() {
				case "http://origin.invalid/start":
					return &http.Response{
						StatusCode: status,
						Header:     http.Header{"Location": {"http://origin.invalid/same"}},
						Body:       http.NoBody,
					}, nil
				case "http://origin.invalid/same":
					return &http.Response{
						StatusCode: status,
						Header:     http.Header{"Location": {"http://other.invalid/hop"}},
						Body:       http.NoBody,
					}, nil
				case "http://other.invalid/hop":
					return &http.Response{
						StatusCode: status,
						Header:     http.Header{"Location": {"http://origin.invalid/back"}},
						Body:       http.NoBody,
					}, nil
				default:
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
				}
			})
			clients, err := newS3Clients(Options{Transport: rt, IsolateEnv: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://origin.invalid/start", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "AWS4-HMAC-SHA256 secret")
			req.Header.Set("X-Amz-Security-Token", "tok-1")
			req.Header.Set("X-Amz-Server-Side-Encryption-Customer-Key", "ssec-key")
			req.Header.Set("Cookie", "sid=abc")
			resp, err := clients.s3Client.Do(req)
			if err != nil {
				t.Fatalf("Do: %v", err)
			}
			_ = resp.Body.Close()
			if len(seen) != 4 {
				t.Fatalf("got %d hops, want 4", len(seen))
			}
			// Same-host redirect keeps headers.
			if seen[1].header.Get("Authorization") == "" || seen[1].header.Get("X-Amz-Security-Token") == "" || seen[1].header.Get("Cookie") == "" {
				t.Fatalf("same-host hop stripped headers unexpectedly: %v", seen[1].header)
			}
			// Cross-host redirect and subsequent bounce-back strip sensitive headers.
			for _, hop := range seen[2:] {
				for _, h := range []string{"Authorization", "X-Amz-Security-Token", "X-Amz-Server-Side-Encryption-Customer-Key", "Cookie"} {
					if v := hop.header.Get(h); v != "" {
						t.Fatalf("hop %s retained sensitive header %s=%q", hop.url, h, v)
					}
				}
			}
		})
	}

	t.Run("stops_after_max_redirects", func(t *testing.T) {
		var hops int
		rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			hops++
			return &http.Response{
				StatusCode: http.StatusTemporaryRedirect,
				Header:     http.Header{"Location": {"http://origin.invalid/loop"}},
				Body:       io.NopCloser(http.NoBody),
			}, nil
		})
		clients, err := newS3Clients(Options{Transport: rt, IsolateEnv: true}, nil)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://origin.invalid/loop", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := clients.s3Client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		if err == nil {
			t.Fatal("expected error after exceeding max redirects")
		}
		if hops != maxS3Redirects {
			t.Fatalf("hops = %d, want %d", hops, maxS3Redirects)
		}
	})

	t.Run("container_creds_client_no_proxy_http", func(t *testing.T) {
		clients, err := newS3Clients(Options{IsolateEnv: false}, func(k string) (string, bool) {
			if k == "HTTP_PROXY" {
				return "http://proxy.invalid:3128", true
			}
			return "", false
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for _, tr := range clients.ownedTransports {
				tr.CloseIdleConnections()
			}
		})
		httpClient := clients.newContainerCredsClient("http")
		tr, ok := httpClient.Transport.(*http.Transport)
		if !ok {
			t.Fatalf("container HTTP transport = %T, want *http.Transport", httpClient.Transport)
		}
		if tr.Proxy != nil {
			t.Fatalf("container HTTP transport Proxy is non-nil, want nil")
		}
		httpsClient := clients.newContainerCredsClient("https")
		if httpsClient.Transport != clients.baseTransport {
			t.Fatalf("container HTTPS transport did not reuse baseTransport")
		}
	})
}

func TestResolveCredentialSourceEnvironment(t *testing.T) {
	const stsAssumeRoleXML = `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>ROLEKEY</AccessKeyId><SecretAccessKey>ROLESECRET</SecretAccessKey><SessionToken>ROLETOK</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`

	var sawSTS bool
	rt := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if !strings.HasPrefix(r.URL.Host, "sts.") {
			t.Errorf("unexpected host %q", r.URL.Host)
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
		}
		sawSTS = true
		if !strings.Contains(r.Header.Get("Authorization"), "ENVSRCKEY") {
			t.Errorf("STS Authorization = %q, want ENVSRCKEY", r.Header.Get("Authorization"))
		}
		if got := r.Header.Get("X-Amz-Security-Token"); got != "ENVSRCTOK" {
			t.Errorf("STS X-Amz-Security-Token = %q, want ENVSRCTOK", got)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/xml"}},
			Body:       io.NopCloser(strings.NewReader(stsAssumeRoleXML)),
		}, nil
	})
	clients, err := newS3Clients(Options{Transport: rt, IsolateEnv: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	env := credEnv{
		ctx:        t.Context(),
		clients:    clients,
		lookup:     func(string) (string, bool) { return "", false },
		region:     "us-east-1",
		accessKey:  "ENVSRCKEY",
		secretKey:  "ENVSRCSECRET",
		sessionTok: "ENVSRCTOK",
	}
	provider, err := env.resolveFromProfile(&config.SharedConfig{
		RoleARN:          "arn:aws:iam::123456789012:role/assumed",
		CredentialSource: "Environment",
	})
	if err != nil {
		t.Fatalf("resolveFromProfile: %v", err)
	}
	creds, err := provider.Retrieve(t.Context())
	if err != nil {
		t.Fatalf("Retrieve: %v", err)
	}
	if !sawSTS || creds.AccessKeyID != "ROLEKEY" {
		t.Fatalf("sawSTS=%t creds.AccessKeyID=%q, want true, ROLEKEY", sawSTS, creds.AccessKeyID)
	}

	// Without env keys, credential_source=Environment returns *ConfigError.
	missingEnv := env
	missingEnv.accessKey = ""
	missingEnv.secretKey = ""
	if _, err := missingEnv.resolveCredentialSource("Environment"); err == nil {
		t.Fatal("resolveCredentialSource(Environment) succeeded without env keys")
	} else if _, ok := errors.AsType[*ConfigError](err); !ok {
		t.Fatalf("resolveCredentialSource(Environment) err = %v (%T), want *ConfigError", err, err)
	}
}
