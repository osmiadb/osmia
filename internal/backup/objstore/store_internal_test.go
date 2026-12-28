package objstore

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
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

func TestFileStoreSettledDirsAreBounded(t *testing.T) {
	base := vfs.NewMem()
	if err := vfs.MkdirAll(base, "/backup"); err != nil {
		t.Fatal(err)
	}
	fs, err := openFile(base, "/backup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })

	dest, err := backupfmt.ParseDestinationID("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	hid, err := ids.HistoryIDFromBytes(bytes.Repeat([]byte{0x11}, ids.HistoryIDSize))
	if err != nil {
		t.Fatal(err)
	}
	hist := backupfmt.HistoryRef{Index: 1, ID: hid}
	ctx := t.Context()
	for i := range 50 {
		key, err := backupfmt.FileKey(dest, hist, 1, "meta", backupfmt.ObjectSeq(i+1), sha256.Sum256([]byte("manifest")))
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

	walKey, err := backupfmt.WALKey(dest, hist, 10, 1, 1, sha256.Sum256([]byte("wal")))
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Put(ctx, walKey, []byte("wal")); err != nil {
		t.Fatalf("Put(%s): %v", walKey.String(), err)
	}
	blobKey, err := backupfmt.FileKey(dest, hist, 1, "meta", 51, sha256.Sum256([]byte("blob")))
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

	settled := func() []string {
		fs.names.mu.Lock()
		defer fs.names.mu.Unlock()
		return slices.Sorted(maps.Keys(fs.names.settled))
	}
	if _, err := fs.List(ctx, ""); err != nil {
		t.Fatal(err)
	}
	histDir := strings.TrimSuffix(backupfmt.HistoryPrefix(dest, hist), "/")
	want := []string{
		histDir + "/f/00000000000000000001/meta",
	}
	if got := settled(); !slices.Equal(got, want) {
		t.Fatalf("settled directories = %q, want %q", got, want)
	}
	if _, ok := lookupTrackedDir("."); ok {
		t.Fatalf("top directory '.' must not be cached in settled")
	}
	if _, ok := lookupTrackedDir("log"); ok {
		t.Fatalf("log directory must not be cached in settled")
	}
	if _, ok := lookupTrackedDir(histDir + "/main/c"); ok {
		t.Fatalf("commit directory must not be cached in settled")
	}
	if _, ok := lookupTrackedDir(histDir + "/main/w"); ok {
		t.Fatalf("shared WAL directory main/w must not be cached in settled")
	}
	for _, dir := range []string{"", ".", "./" + histDir + "/main/w/", histDir + "//main/w"} {
		if err := fs.names.ensureDir(dir); err != nil {
			t.Fatalf("ensureDir(%q): %v", dir, err)
		}
	}

	// Removing h/ and writing only a file key must recreate h/ and the
	// directories below it.
	if err := vfs.RemoveAll(base, "/backup/h"); err != nil {
		t.Fatal(err)
	}
	if err := fs.Put(ctx, blobKey, []byte("after-clear")); err != nil {
		t.Fatalf("Put after RemoveAll(h): %v", err)
	}
	got, err := fs.Get(ctx, blobKey)
	if err != nil || string(got) != "after-clear" {
		t.Fatalf("Get after RemoveAll(shards) = %q, %v; want after-clear", got, err)
	}
}

// probeFS calls probe before each new directory, each change of a name, and
// each sync of a directory of its Root.
type probeFS struct {
	vfs.FS
	probe func(op string)
}

func (p probeFS) OpenRoot(dir string) (vfs.Root, error) {
	r, err := p.FS.OpenRoot(dir)
	return probeRoot{Root: r, probe: p.probe}, err
}

type probeRoot struct {
	vfs.Root
	probe func(op string)
}

func (r probeRoot) MkdirAll(name string) error {
	r.probe("mkdir " + path.Dir(name))
	return r.Root.MkdirAll(name)
}

func (r probeRoot) Rename(oldname, newname string) error {
	r.probe("rename " + path.Dir(newname))
	return r.Root.Rename(oldname, newname)
}

func (r probeRoot) Link(oldname, newname string) error {
	r.probe("link " + path.Dir(newname))
	return r.Root.Link(oldname, newname)
}

func (r probeRoot) Remove(name string) error {
	r.probe("remove " + path.Dir(name))
	return r.Root.Remove(name)
}

func (r probeRoot) SyncDir(name string) error {
	r.probe("sync " + name)
	return r.Root.SyncDir(name)
}

// openMemFileStore opens a file store on a new in-memory disk. wrap puts the
// file system of a test around that disk.
func openMemFileStore(t *testing.T, wrap func(vfs.FS) vfs.FS) *fileStore {
	t.Helper()
	disk := vfs.NewMem()
	if err := vfs.MkdirAll(disk, "/backup"); err != nil {
		t.Fatal(err)
	}
	fs, err := openFile(wrap(disk), "/backup")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	return fs
}

// lockTrace holds what a file store did, and what it did without the lock of
// its names.
type lockTrace struct {
	seen, unlocked []string
}

func openTracedFileStore(t *testing.T) (*fileStore, *lockTrace) {
	t.Helper()
	trace := &lockTrace{}
	var fs *fileStore
	fs = openMemFileStore(t, func(disk vfs.FS) vfs.FS {
		return probeFS{FS: disk, probe: func(op string) {
			trace.seen = append(trace.seen, op)
			if fs.names.mu.TryLock() {
				fs.names.mu.Unlock()
				trace.unlocked = append(trace.unlocked, op)
			}
		}}
	})
	// Opening the store does nothing that a test traces.
	*trace = lockTrace{}
	return fs, trace
}

// Another goroutine that settles a directory between the change of a name and
// its sync would take the change as durable.
func TestFileStoreHoldsTheLockFromAChangeToTheEndOfItsSync(t *testing.T) {
	fs, trace := openTracedFileStore(t)
	key := testBaseManifestKey(t)
	dir := path.Dir(key.String())
	bootDir := path.Dir(dir)
	filesDir := path.Dir(bootDir)
	histDir := path.Dir(filesDir)
	destDir := path.Dir(histDir)
	if err := fs.Put(t.Context(), key, []byte("blob")); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Get(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if err := fs.PutExclusive(t.Context(), key, []byte("blob")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("PutExclusive conflict = %v, want ErrAlreadyExists", err)
	}
	if err := fs.Delete(t.Context(), key); err != nil {
		t.Fatalf("Delete = %v, want nil", err)
	}
	if want := []string{
		"mkdir .", "sync .",
		"mkdir .", "sync .", "mkdir h", "sync h", "mkdir " + destDir, "sync " + destDir,
		"mkdir " + histDir, "sync " + histDir, "mkdir " + filesDir, "sync " + filesDir,
		"mkdir " + bootDir, "sync " + bootDir,
		"rename " + dir, "sync " + dir,
		"sync .tmp",
		"sync " + dir,
		"sync .", "sync .", "sync h", "sync " + destDir, "sync " + histDir, "sync " + filesDir, "sync " + bootDir,
		"link " + dir, "remove .tmp",
		"remove " + dir, "sync " + dir,
		"remove " + bootDir, "sync " + bootDir,
		"remove " + filesDir, "sync " + filesDir,
	}; !slices.Equal(trace.seen, want) {
		t.Fatalf("Put, Get, PutExclusive conflict, and Delete did %q, want %q", trace.seen, want)
	}
	if want := []string{"sync .tmp", "remove .tmp"}; !slices.Equal(trace.unlocked, want) {
		t.Fatalf("store did %q without its lock, want %q", trace.unlocked, want)
	}
}

func TestFileStoreHoldsTheLockOverTheDirectoryOfABase(t *testing.T) {
	fs, trace := openTracedFileStore(t)
	key := testBaseManifestKey(t)
	dir := path.Dir(key.String())
	bootDir := path.Dir(dir)
	filesDir := path.Dir(bootDir)
	histDir := path.Dir(filesDir)
	destDir := path.Dir(histDir)
	if err := fs.Put(t.Context(), key, []byte("manifest")); err != nil {
		t.Fatal(err)
	}
	if err := fs.PutExclusive(t.Context(), key, []byte("manifest")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("PutExclusive conflict = %v, want ErrAlreadyExists", err)
	}
	if err := fs.Delete(t.Context(), key); err != nil {
		t.Fatalf("Delete = %v, want nil", err)
	}
	if want := []string{
		"mkdir .", "sync .",
		"mkdir .", "sync .", "mkdir h", "sync h", "mkdir " + destDir, "sync " + destDir,
		"mkdir " + histDir, "sync " + histDir, "mkdir " + filesDir, "sync " + filesDir,
		"mkdir " + bootDir, "sync " + bootDir,
		"rename " + dir, "sync " + dir,
		"sync .tmp",
		"sync .", "sync .", "sync h", "sync " + destDir, "sync " + histDir, "sync " + filesDir, "sync " + bootDir,
		"link " + dir, "sync " + dir, "remove .tmp",
		"remove " + dir, "sync " + dir,
		"remove " + bootDir, "sync " + bootDir,
		"remove " + filesDir, "sync " + filesDir,
	}; !slices.Equal(trace.seen, want) {
		t.Fatalf("Put, PutExclusive conflict, and Delete did %q, want %q", trace.seen, want)
	}
	if want := []string{"sync .tmp", "remove .tmp"}; !slices.Equal(trace.unlocked, want) {
		t.Fatalf("store did %q without its lock, want %q", trace.unlocked, want)
	}
}

func testBaseManifestKey(t *testing.T) backupfmt.ObjectKey {
	t.Helper()
	dest, err := backupfmt.ParseDestinationID("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	hid, err := ids.HistoryIDFromBytes(bytes.Repeat([]byte{0x11}, ids.HistoryIDSize))
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.FileKey(dest, backupfmt.HistoryRef{Index: 1, ID: hid}, 1, "meta", 1, sha256.Sum256([]byte("manifest")))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// The directory of a name is made under the same lock as the name, so a caller
// of publish or link does not make it.
func TestDurableNamesMakeTheParentDirectory(t *testing.T) {
	changes := map[string]func(n *durableNames, oldname, newname string) error{
		"publish": (*durableNames).publish,
		"link":    (*durableNames).link,
	}
	for _, name := range slices.Sorted(maps.Keys(changes)) {
		t.Run(name, func(t *testing.T) {
			fs := openMemFileStore(t, func(disk vfs.FS) vfs.FS { return disk })
			key := testBaseManifestKey(t)
			tmp := path.Join(tmpDirName, "source")
			if err := fs.writeSyncedFile(OpPut, key, tmp, []byte("manifest")); err != nil {
				t.Fatal(err)
			}
			if err := changes[name](fs.names, tmp, key.String()); err != nil {
				t.Fatalf("%s into an absent directory = %v, want nil", name, err)
			}
			got, err := fs.Get(t.Context(), key)
			if err != nil || string(got) != "manifest" {
				t.Fatalf("Get = %q, %v; want manifest", got, err)
			}
		})
	}
}

// listFailFS returns the error of fail from each List of its Root that fail
// gives an error for.
type listFailFS struct {
	vfs.FS
	fail func(name string) error
}

func (f listFailFS) OpenRoot(dir string) (vfs.Root, error) {
	r, err := f.FS.OpenRoot(dir)
	return listFailRoot{Root: r, fail: f.fail}, err
}

type listFailRoot struct {
	vfs.Root
	fail func(name string) error
}

func (r listFailRoot) List(name string) ([]string, error) {
	if err := r.fail(name); err != nil {
		return nil, err
	}
	return r.Root.List(name)
}

func TestFileStoreDeleteFailsWhenItCannotListTheDirectoryOfABase(t *testing.T) {
	key := testBaseManifestKey(t)
	baseDir := path.Dir(key.String())
	failList, hit := false, false
	fs := openMemFileStore(t, func(disk vfs.FS) vfs.FS {
		return listFailFS{FS: disk, fail: func(name string) error {
			if failList && name == baseDir {
				hit = true
				return syscall.EIO
			}
			return nil
		}}
	})
	if err := fs.Put(t.Context(), key, []byte("manifest")); err != nil {
		t.Fatal(err)
	}
	failList = true
	err := fs.Delete(t.Context(), key)
	failList = false
	if !hit {
		t.Fatalf("list fault on %q did not fire", baseDir)
	}
	if _, ok := errors.AsType[*StoreError](err); !ok ||
		errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("Delete with list failure = %v, want *StoreError for I/O failure", err)
	}
	if err := fs.Delete(t.Context(), key); err != nil {
		t.Fatalf("retry Delete = %v, want nil", err)
	}
	dirs, err := fs.root.List(path.Dir(path.Dir(baseDir)))
	if err != nil || len(dirs) != 0 {
		t.Fatalf("f/ after retry Delete = %q, %v; want empty", dirs, err)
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
