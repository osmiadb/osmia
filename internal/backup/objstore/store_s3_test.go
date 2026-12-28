package objstore_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func TestS3PrefixIsolationAndPagination(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk", MaxListKeys: 2, MaxListUploads: 2})
	t.Cleanup(srv.Close)

	stA := openS3FakeStore(t, srv, "alpha", nil)
	stB := openS3FakeStore(t, srv, "alpha2", nil)
	ctx := t.Context()

	for i := range 5 {
		k := testWalKey(t, "meta", logentry.LSN(i+1), logentry.LSN(i+1))
		if err := stA.Put(ctx, k, []byte("a")); err != nil {
			t.Fatal(err)
		}
	}
	if err := stB.Put(ctx, backupfmt.MarkerKey(), []byte("sibling")); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		k := testBlobKey(t, "meta", "mp-"+string(rune('0'+i)))
		if _, err := stA.StartMultipart(ctx, k, 10<<20); err != nil {
			t.Fatal(err)
		}
	}

	objs, err := stA.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 5 {
		t.Fatalf("List alpha got %d objects, want 5", len(objs))
	}
	inc, err := stA.ListIncomplete(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(inc) != 3 {
		t.Fatalf("ListIncomplete alpha got %d uploads, want 3", len(inc))
	}
}

func TestS3ConditionalCreateModes(t *testing.T) {
	ctx := t.Context()
	marker := backupfmt.MarkerKey()

	cases := []struct {
		name       string
		mode       s3fake.ConditionalCreateMode
		preCreate  bool
		wantErr    error
		wantStatus int
	}{
		{"412_exists", s3fake.Conditional412, true, objstore.ErrAlreadyExists, http.StatusPreconditionFailed},
		{"409_conflict", s3fake.Conditional409, true, objstore.ErrConflict, http.StatusConflict},
		{"501_unsupported", s3fake.Conditional501, false, objstore.ErrConditionalCreateUnsupported, http.StatusNotImplemented},
		{"405_unsupported", s3fake.Conditional405, false, objstore.ErrConditionalCreateUnsupported, http.StatusMethodNotAllowed},
		{"400_conditional_unsupported", s3fake.Conditional400, false, objstore.ErrConditionalCreateUnsupported, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := s3fake.New(s3fake.Options{Bucket: "bk", ConditionalMode: tc.mode})
			t.Cleanup(srv.Close)
			st := openS3FakeStore(t, srv, "", nil)
			if tc.preCreate {
				if err := st.Put(ctx, marker, []byte("existing")); err != nil {
					t.Fatal(err)
				}
			}
			err := st.PutExclusive(ctx, marker, []byte("new"))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("PutExclusive err = %v, want %v", err, tc.wantErr)
			}
			se, ok := errors.AsType[*objstore.StoreError](err)
			if !ok {
				t.Fatalf("err type = %T, want *StoreError", err)
			}
			if status, ok := se.StatusCode.Get(); !ok || status != tc.wantStatus {
				t.Fatalf("StatusCode = %v (ok=%t), want %d", status, ok, tc.wantStatus)
			}
		})
	}

	t.Run("ignore_if_none_match_simulates_overwrite", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "bk", ConditionalMode: s3fake.ConditionalIgnore})
		t.Cleanup(srv.Close)
		st := openS3FakeStore(t, srv, "", nil)
		if err := st.Put(ctx, marker, []byte("existing")); err != nil {
			t.Fatal(err)
		}
		if err := st.PutExclusive(ctx, marker, []byte("overwritten")); err != nil {
			t.Fatalf("expected 200 overwrite simulation, got %v", err)
		}
		raw, ok := srv.RawObject(marker.String())
		if !ok || string(raw) != "overwritten" {
			t.Fatalf("raw object = %q (ok=%t), want overwritten", raw, ok)
		}
	})
}

// TestS3PutExclusiveOnceSendsOneRequest checks that no layer of the client sends
// the request again after an answer that says nothing about the object, or after
// no answer. A read before it leaves an open connection, which the client uses
// again.
func TestS3PutExclusiveOnceSendsOneRequest(t *testing.T) {
	key := backupfmt.FirstItemKey()
	for name, fault := range map[string]s3fake.FaultAction{
		"500":                 {Status: http.StatusInternalServerError, Code: "InternalError"},
		"503":                 {Status: http.StatusServiceUnavailable, Code: "SlowDown"},
		"closed connection":   {CloseConn: true},
		"closed after a part": {CloseConn: true, TearBodyBytes: 1},
	} {
		for _, reused := range []bool{false, true} {
			t.Run(name+"/reused="+strconv.FormatBool(reused), func(t *testing.T) {
				srv := s3fake.New(s3fake.Options{Bucket: "bk"})
				t.Cleanup(srv.Close)
				st := openS3FakeStore(t, srv, "", nil)
				if reused {
					if _, err := st.Get(t.Context(), key); !errors.Is(err, objstore.ErrNotFound) {
						t.Fatalf("Get = %v, want ErrNotFound", err)
					}
				}
				srv.ClearRequests()
				srv.SetFault(func(*http.Request) s3fake.FaultAction { return fault })
				if err := st.PutExclusiveOnce(t.Context(), key, []byte("start")); !errors.Is(err, objstore.ErrUnreachable) {
					t.Errorf("PutExclusiveOnce = %v, want ErrUnreachable", err)
				}
				reqs := srv.Requests()
				if len(reqs) != 1 || reqs[0].Method != http.MethodPut || reqs[0].IfNoneMatch != "*" {
					t.Errorf("%d requests, want 1 conditional PUT: %+v", len(reqs), reqs)
				}
			})
		}
	}
}

func TestS3PathStyleValidationAndAutoSelection(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "test-bucket"})
	t.Cleanup(srv.Close)

	for _, bad := range []string{"", "TRUE", "FALSE", "1", "0", "yes", " true"} {
		_, err := objstore.Open(t.Context(), "s3://test-bucket", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":            "us-east-1",
				"AWS_ACCESS_KEY_ID":     "k",
				"AWS_SECRET_ACCESS_KEY": "s",
				"AWS_ENDPOINT_URL_S3":   srv.URL(),
				"AWS_S3_USE_PATH_STYLE": bad,
			}),
			Transport:  srv.Transport(),
			IsolateEnv: true,
		})
		if _, ok := errors.AsType[*objstore.ConfigError](err); !ok {
			t.Errorf("AWS_S3_USE_PATH_STYLE=%q err = %v, want *ConfigError", bad, err)
		}
	}

	autoCases := []struct {
		endpoint string
		want     s3fake.RoutingStyle
	}{
		{"http://localhost:9000", s3fake.RoutingPathStyle},
		{"http://127.0.0.1:9000", s3fake.RoutingPathStyle},
		{"http://[::1]:9000", s3fake.RoutingPathStyle},
		{"http://s3.example.test:9000", s3fake.RoutingVirtualHosted},
		{"http://LOCALHOST:9000", s3fake.RoutingVirtualHosted},
	}
	for _, tc := range autoCases {
		t.Run(tc.endpoint, func(t *testing.T) {
			srv.ClearRequests()
			st := openS3FakeStore(t, srv, "", map[string]string{"AWS_ENDPOINT_URL_S3": tc.endpoint})
			if err := st.Put(t.Context(), backupfmt.MarkerKey(), []byte("x")); err != nil {
				t.Fatal(err)
			}
			reqs := srv.Requests()
			if len(reqs) == 0 || reqs[0].Routing != tc.want {
				t.Fatalf("endpoint %q used routing %v, want %v", tc.endpoint, reqs[0].Routing, tc.want)
			}
		})
	}
}

func TestS3IsolatesAmbientEnvAndSharedConfig(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk"})
	t.Cleanup(srv.Close)

	fakeHome := t.TempDir()
	awsDir := filepath.Join(fakeHome, ".aws")
	if err := os.MkdirAll(awsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(awsDir, "credentials"), []byte("[default]\naws_access_key_id=HOMEKEY\naws_secret_access_key=HOMESECRET\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(awsDir, "config"), []byte("[default]\nregion=ap-south-2\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("HOME", fakeHome)
	t.Setenv("AWS_REGION", "eu-north-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "POISONKEY")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "POISONSECRET")
	t.Setenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:1")
	t.Setenv("AWS_S3_USE_PATH_STYLE", "invalid-ambient")

	for _, tc := range []struct {
		name    string
		isolate bool
	}{
		{"isolate_true", true},
		{"isolate_false", false},
	} {
		t.Run(tc.name+"_explicit_lookup", func(t *testing.T) {
			srv.ClearRequests()
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":            "us-west-2",
					"AWS_ACCESS_KEY_ID":     "GOODKEY",
					"AWS_SECRET_ACCESS_KEY": "GOODSECRET",
					"AWS_ENDPOINT_URL_S3":   srv.URL(),
				}),
				Transport:  srv.Transport(),
				IsolateEnv: tc.isolate,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := st.Put(t.Context(), backupfmt.MarkerKey(), []byte("ok")); err != nil {
				t.Fatal(err)
			}
			reqs := srv.Requests()
			if len(reqs) != 1 {
				t.Fatalf("got %d requests, want 1", len(reqs))
			}
			auth := reqs[0].AuthHeader
			if !strings.Contains(auth, "GOODKEY") || !strings.Contains(auth, "us-west-2") {
				t.Fatalf("Authorization = %q, want GOODKEY and us-west-2", auth)
			}
			for _, leaked := range []string{"POISONKEY", "HOMEKEY", "eu-north-1", "ap-south-2"} {
				if strings.Contains(auth, leaked) {
					t.Fatalf("Authorization leaked ambient setting %q: %q", leaked, auth)
				}
			}
		})

		t.Run(tc.name+"_omits_creds", func(t *testing.T) {
			srv.ClearRequests()
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":          "us-west-2",
					"AWS_ENDPOINT_URL_S3": srv.URL(),
				}),
				Transport:  srv.Transport(),
				IsolateEnv: tc.isolate,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			err = st.Put(t.Context(), backupfmt.MarkerKey(), []byte("ok"))
			if !tc.isolate && err == nil {
				t.Fatalf("isolate_false without creds unexpectedly succeeded")
			}
			for _, req := range srv.Requests() {
				for _, leaked := range []string{"POISONKEY", "HOMEKEY", "eu-north-1", "ap-south-2"} {
					if strings.Contains(req.AuthHeader, leaked) {
						t.Fatalf("request leaked ambient setting %q: %+v", leaked, req)
					}
				}
			}
		})

		t.Run(tc.name+"_omits_region", func(t *testing.T) {
			_, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_ACCESS_KEY_ID":     "GOODKEY",
					"AWS_SECRET_ACCESS_KEY": "GOODSECRET",
					"AWS_ENDPOINT_URL_S3":   srv.URL(),
				}),
				Transport:  srv.Transport(),
				IsolateEnv: tc.isolate,
			})
			if _, ok := errors.AsType[*objstore.ConfigError](err); !ok {
				t.Fatalf("Open without region err = %v, want *ConfigError", err)
			}
		})
	}

	t.Run("shared_config_files_respect_isolate_flag", func(t *testing.T) {
		cfgFile := filepath.Join(awsDir, "config")
		credFile := filepath.Join(awsDir, "credentials")
		env := mapLookup(map[string]string{
			"AWS_CONFIG_FILE":             cfgFile,
			"AWS_SHARED_CREDENTIALS_FILE": credFile,
			"AWS_ENDPOINT_URL_S3":         srv.URL(),
		})

		// IsolateEnv=true ignores shared config files even when named in LookupEnv.
		if _, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv:  env,
			Transport:  srv.Transport(),
			IsolateEnv: true,
		}); err == nil {
			t.Fatal("IsolateEnv=true loaded shared config files")
		} else if _, ok := errors.AsType[*objstore.ConfigError](err); !ok {
			t.Fatalf("IsolateEnv=true err = %v, want *ConfigError", err)
		}

		// IsolateEnv=false loads explicit shared config files while ignoring ambient env.
		srv.ClearRequests()
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv:  env,
			Transport:  srv.Transport(),
			IsolateEnv: false,
		})
		if err != nil {
			t.Fatalf("IsolateEnv=false with explicit shared files: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Put(t.Context(), backupfmt.MarkerKey(), []byte("ok")); err != nil {
			t.Fatal(err)
		}
		reqs := srv.Requests()
		if len(reqs) != 1 {
			t.Fatalf("got %d requests, want 1", len(reqs))
		}
		auth := reqs[0].AuthHeader
		if !strings.Contains(auth, "HOMEKEY") || !strings.Contains(auth, "ap-south-2") {
			t.Fatalf("Authorization = %q, want HOMEKEY and ap-south-2", auth)
		}
		if strings.Contains(auth, "POISONKEY") || strings.Contains(auth, "eu-north-1") {
			t.Fatalf("Authorization leaked ambient env: %q", auth)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type errReadCloser struct {
	err error
}

func (e errReadCloser) Read([]byte) (int, error) { return 0, e.err }
func (e errReadCloser) Close() error             { return nil }

func TestS3ErrorRedactionAndUnreachable(t *testing.T) {
	// URL query secrets must not appear in ConfigError.
	_, err := objstore.Open(t.Context(), "s3://bk/prefix?X-Amz-Signature=TOPSECRET123", objstore.Options{IsolateEnv: true})
	if err == nil || strings.Contains(err.Error(), "TOPSECRET123") || strings.Contains(err.Error(), "X-Amz-Signature") {
		t.Fatalf("ConfigError leaked query secret: %v", err)
	}

	// Backend error text and endpoint details must not appear in StoreError.
	srv := s3fake.New(s3fake.Options{Bucket: "bk"})
	t.Cleanup(srv.Close)
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		return s3fake.FaultAction{
			Status:  http.StatusForbidden,
			Code:    "AccessDenied",
			Message: "secret-xml-detail-XYZ987",
		}
	})
	st := openS3FakeStore(t, srv, "", nil)
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"put", func() error { return st.Put(t.Context(), backupfmt.MarkerKey(), []byte("x")) }},
		{"put_exclusive", func() error { return st.PutExclusive(t.Context(), backupfmt.MarkerKey(), []byte("x")) }},
	} {
		err = tc.call()
		if err == nil {
			t.Fatalf("%s: expected error on 403", tc.name)
		}
		if strings.Contains(err.Error(), "secret-xml-detail-XYZ987") || strings.Contains(err.Error(), srv.URL()) {
			t.Fatalf("%s: StoreError leaked backend detail or URL: %v", tc.name, err)
		}
		se, ok := errors.AsType[*objstore.StoreError](err)
		if !ok {
			t.Fatalf("%s: err type = %T, want *StoreError", tc.name, err)
		}
		if status, ok := se.StatusCode.Get(); !ok || status != http.StatusForbidden {
			t.Fatalf("%s: StatusCode = %v (ok=%t), want 403", tc.name, status, ok)
		}
	}

	// Connection reset maps to ErrUnreachable on both Get and PutExclusive.
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		return s3fake.FaultAction{CloseConn: true}
	})
	if _, err := st.Get(t.Context(), backupfmt.MarkerKey()); !errors.Is(err, objstore.ErrUnreachable) || strings.Contains(err.Error(), srv.URL()) {
		t.Fatalf("Get on closed conn = %v, want redacted ErrUnreachable", err)
	}
	if err := st.PutExclusive(t.Context(), backupfmt.MarkerKey(), []byte("x")); !errors.Is(err, objstore.ErrUnreachable) || strings.Contains(err.Error(), srv.URL()) {
		t.Fatalf("PutExclusive on closed conn = %v, want redacted ErrUnreachable", err)
	}

	// Raw connect errors never leak URLs, queries, or secrets on any S3 op.
	const secretConn = "http://secret.endpoint.invalid/?X-Amz-Signature=CONNSECRET999"
	tr := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial tcp " + secretConn + ": connection refused")
	})
	rawSt, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
		LookupEnv: mapLookup(map[string]string{
			"AWS_REGION":            "us-east-1",
			"AWS_ACCESS_KEY_ID":     "k",
			"AWS_SECRET_ACCESS_KEY": "s",
			"AWS_ENDPOINT_URL_S3":   "http://secret.endpoint.invalid",
		}),
		Transport:  tr,
		IsolateEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawSt.Close() })
	marker := backupfmt.MarkerKey()
	fakeUpload := objstore.MultipartUpload{Key: marker, UploadID: "u1", PartSize: objstore.MinMultipartPartSize}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"put_exclusive", func() error { return rawSt.PutExclusive(t.Context(), marker, []byte("x")) }},
		{"put", func() error { return rawSt.Put(t.Context(), marker, []byte("x")) }},
		{"get", func() error { _, err := rawSt.Get(t.Context(), marker); return err }},
		{"get_range", func() error { _, err := rawSt.GetRange(t.Context(), marker, 0, 10); return err }},
		{"get_range_zero", func() error { _, err := rawSt.GetRange(t.Context(), marker, 0, 0); return err }},
		{"list", func() error { _, err := rawSt.List(t.Context(), ""); return err }},
		{"delete", func() error { return rawSt.Delete(t.Context(), marker) }},
		{"start_multipart", func() error { _, err := rawSt.StartMultipart(t.Context(), marker, 10<<20); return err }},
		{"upload_part", func() error { _, err := rawSt.UploadPart(t.Context(), fakeUpload, 1, []byte("x")); return err }},
		{"list_parts", func() error { _, err := rawSt.ListUploadedParts(t.Context(), fakeUpload); return err }},
		{"complete_multipart", func() error {
			return rawSt.CompleteMultipart(t.Context(), fakeUpload, []objstore.CompletedPart{{PartNumber: 1, ETag: "e1"}})
		}},
		{"list_incomplete", func() error { _, err := rawSt.ListIncomplete(t.Context(), ""); return err }},
		{"abort_incomplete", func() error {
			return rawSt.AbortIncomplete(t.Context(), objstore.IncompleteUpload{Key: marker, UploadID: "u1"})
		}},
	} {
		err := tc.call()
		if !errors.Is(err, objstore.ErrUnreachable) {
			t.Errorf("%s connect err = %v, want ErrUnreachable", tc.name, err)
		}
		if strings.Contains(err.Error(), "CONNSECRET999") || strings.Contains(err.Error(), "secret.endpoint.invalid") {
			t.Errorf("%s connect err leaked secret or URL: %v", tc.name, err)
		}
	}
}

func TestS3NonexistentBucketNotErrNotFound(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "real-bucket"})
	t.Cleanup(srv.Close)

	st, err := objstore.Open(t.Context(), "s3://missing-bucket", objstore.Options{
		LookupEnv: mapLookup(map[string]string{
			"AWS_REGION":            "us-east-1",
			"AWS_ACCESS_KEY_ID":     "test-access",
			"AWS_SECRET_ACCESS_KEY": "test-secret",
			"AWS_ENDPOINT_URL_S3":   srv.URL(),
		}),
		Transport:  srv.Transport(),
		IsolateEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := t.Context()
	marker := backupfmt.MarkerKey()
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"get", func() error { _, err := st.Get(ctx, marker); return err }},
		{"get_range", func() error { _, err := st.GetRange(ctx, marker, 0, 10); return err }},
		{"list", func() error { _, err := st.List(ctx, ""); return err }},
		{"delete", func() error { return st.Delete(ctx, marker) }},
		{"start_multipart", func() error { _, err := st.StartMultipart(ctx, marker, 10<<20); return err }},
		{"abort_incomplete", func() error {
			return st.AbortIncomplete(ctx, objstore.IncompleteUpload{Key: marker, UploadID: "u1"})
		}},
		{"put_exclusive", func() error { return st.PutExclusive(ctx, marker, []byte("x")) }},
		{"put", func() error { return st.Put(ctx, marker, []byte("x")) }},
		{"list_incomplete", func() error { _, err := st.ListIncomplete(ctx, ""); return err }},
	} {
		err := tc.call()
		if err == nil {
			t.Errorf("%s on missing bucket returned nil", tc.name)
			continue
		}
		if errors.Is(err, objstore.ErrNotFound) {
			t.Errorf("%s on missing bucket matched ErrNotFound: %v", tc.name, err)
		}
		if !errors.Is(err, objstore.ErrBucketNotFound) {
			t.Errorf("%s on missing bucket = %v, want ErrBucketNotFound", tc.name, err)
		}
	}

	// Bodyless 404 on HEAD (GetRange n=0) maps to ErrNotFound, while bodyless
	// 404 on Delete is not treated as an absent object.
	tr := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Header:     http.Header{},
			Body:       http.NoBody,
		}, nil
	})
	bodylessSt, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
		LookupEnv: mapLookup(map[string]string{
			"AWS_REGION":            "us-east-1",
			"AWS_ACCESS_KEY_ID":     "k",
			"AWS_SECRET_ACCESS_KEY": "s",
			"AWS_ENDPOINT_URL_S3":   "http://127.0.0.1:9000",
		}),
		Transport:  tr,
		IsolateEnv: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bodylessSt.Close() })
	if _, err := bodylessSt.GetRange(ctx, marker, 0, 0); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("bodyless 404 on HEAD GetRange(n=0) = %v, want ErrNotFound", err)
	}
	if err := bodylessSt.Delete(ctx, marker); err == nil || errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("bodyless 404 on Delete = %v, want non-ErrNotFound error", err)
	}
}

func TestS3PreSendErrorNotUnreachable(t *testing.T) {
	calls := 0
	tr := roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody}, nil
	})
	// Invalid region fails endpoint resolution inside the SDK before any HTTP request is sent.
	st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
		LookupEnv: mapLookup(map[string]string{
			"AWS_REGION":            "invalid region!",
			"AWS_ACCESS_KEY_ID":     "k",
			"AWS_SECRET_ACCESS_KEY": "s",
			"AWS_ENDPOINT_URL_S3":   "http://127.0.0.1:9000",
		}),
		Transport:  tr,
		IsolateEnv: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	err = st.Put(t.Context(), backupfmt.MarkerKey(), []byte("x"))
	if err == nil {
		t.Fatal("Put with invalid region unexpectedly succeeded")
	}
	if calls != 0 {
		t.Fatalf("expected 0 HTTP requests on pre-send error, got %d", calls)
	}
	if errors.Is(err, objstore.ErrUnreachable) {
		t.Fatalf("pre-send error classified as ErrUnreachable: %v", err)
	}
}

func TestS3BodyReadCancellationParity(t *testing.T) {
	marker := backupfmt.MarkerKey()
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		tr := roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Length": {"16"}},
				Body:       errReadCloser{err: want},
			}, nil
		})
		st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
			LookupEnv: mapLookup(map[string]string{
				"AWS_REGION":            "us-east-1",
				"AWS_ACCESS_KEY_ID":     "k",
				"AWS_SECRET_ACCESS_KEY": "s",
				"AWS_ENDPOINT_URL_S3":   "http://127.0.0.1:9000",
			}),
			Transport:  tr,
			IsolateEnv: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if _, err := st.Get(t.Context(), marker); !errors.Is(err, want) || errors.Is(err, objstore.ErrUnreachable) {
			t.Fatalf("Get body %v = %v, want %v (not ErrUnreachable)", want, err, want)
		}
		if _, err := st.GetRange(t.Context(), marker, 0, 8); !errors.Is(err, want) || errors.Is(err, objstore.ErrUnreachable) {
			t.Fatalf("GetRange body %v = %v, want %v (not ErrUnreachable)", want, err, want)
		}
	}
}

func TestS3TruncatedListingWithoutTokenFails(t *testing.T) {
	marker := backupfmt.MarkerKey()
	upload := objstore.MultipartUpload{Key: marker, UploadID: "u1", PartSize: objstore.MinMultipartPartSize}

	cases := []struct {
		name string
		body string
		call func(objstore.Store) error
	}{
		{
			name: "list_missing_token",
			body: `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bk</Name><IsTruncated>true</IsTruncated><Contents><Key>marker</Key><Size>1</Size></Contents></ListBucketResult>`,
			call: func(st objstore.Store) error { _, err := st.List(t.Context(), ""); return err },
		},
		{
			name: "list_non_advancing_token",
			body: `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bk</Name><IsTruncated>true</IsTruncated><NextContinuationToken>same</NextContinuationToken><Contents><Key>marker</Key><Size>1</Size></Contents></ListBucketResult>`,
			call: func(st objstore.Store) error { _, err := st.List(t.Context(), ""); return err },
		},
		{
			name: "list_incomplete_missing_marker",
			body: `<?xml version="1.0" encoding="UTF-8"?><ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bk</Bucket><IsTruncated>true</IsTruncated><Upload><Key>marker</Key><UploadId>u1</UploadId></Upload></ListMultipartUploadsResult>`,
			call: func(st objstore.Store) error { _, err := st.ListIncomplete(t.Context(), ""); return err },
		},
		{
			name: "list_incomplete_non_advancing_marker",
			body: `<?xml version="1.0" encoding="UTF-8"?><ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bk</Bucket><IsTruncated>true</IsTruncated><NextKeyMarker>marker</NextKeyMarker><NextUploadIdMarker>u1</NextUploadIdMarker><Upload><Key>marker</Key><UploadId>u1</UploadId></Upload></ListMultipartUploadsResult>`,
			call: func(st objstore.Store) error { _, err := st.ListIncomplete(t.Context(), ""); return err },
		},
		{
			name: "list_parts_missing_marker",
			body: `<?xml version="1.0" encoding="UTF-8"?><ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bk</Bucket><Key>marker</Key><UploadId>u1</UploadId><IsTruncated>true</IsTruncated><Part><PartNumber>1</PartNumber><ETag>"e1"</ETag><Size>1</Size></Part></ListPartsResult>`,
			call: func(st objstore.Store) error { _, err := st.ListUploadedParts(t.Context(), upload); return err },
		},
		{
			name: "list_parts_non_advancing_marker",
			body: `<?xml version="1.0" encoding="UTF-8"?><ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bk</Bucket><Key>marker</Key><UploadId>u1</UploadId><IsTruncated>true</IsTruncated><NextPartNumberMarker>1</NextPartNumberMarker><Part><PartNumber>1</PartNumber><ETag>"e1"</ETag><Size>1</Size></Part></ListPartsResult>`,
			call: func(st objstore.Store) error { _, err := st.ListUploadedParts(t.Context(), upload); return err },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			tr := roundTripFunc(func(*http.Request) (*http.Response, error) {
				calls++
				if calls > 3 {
					return nil, errors.New("loop did not terminate on non-advancing marker")
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"application/xml"}},
					Body:       io.NopCloser(strings.NewReader(tc.body)),
				}, nil
			})
			st, err := objstore.Open(t.Context(), "s3://bk", objstore.Options{
				LookupEnv: mapLookup(map[string]string{
					"AWS_REGION":            "us-east-1",
					"AWS_ACCESS_KEY_ID":     "k",
					"AWS_SECRET_ACCESS_KEY": "s",
					"AWS_ENDPOINT_URL_S3":   "http://127.0.0.1:9000",
				}),
				Transport:  tr,
				IsolateEnv: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			if err := tc.call(st); err == nil {
				t.Fatalf("%s unexpectedly succeeded on truncated listing", tc.name)
			}
		})
	}
}

func TestS3ChecksumDefaultsWhenRequired(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "bk"})
	t.Cleanup(srv.Close)

	hasPutChecksum := func(h http.Header) bool {
		return h.Get("X-Amz-Checksum-Crc32") != "" ||
			h.Get("X-Amz-Sdk-Checksum-Algorithm") != "" ||
			h.Get("X-Amz-Trailer") != ""
	}

	// Default configuration sends neither request checksum headers nor response checksum mode.
	defSt := openS3FakeStore(t, srv, "", nil)
	if err := defSt.Put(t.Context(), backupfmt.MarkerKey(), []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if _, err := defSt.Get(t.Context(), backupfmt.MarkerKey()); err != nil {
		t.Fatal(err)
	}
	reqs := srv.Requests()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
	if hasPutChecksum(reqs[0].Header) {
		t.Fatalf("default Put sent unexpected checksum headers: %v", reqs[0].Header)
	}
	if reqs[1].Header.Get("X-Amz-Checksum-Mode") != "" {
		t.Fatalf("default Get sent unexpected X-Amz-Checksum-Mode: %v", reqs[1].Header)
	}

	// Explicit when_supported enables both headers (proves the probe detects changes).
	srv.ClearRequests()
	supSt := openS3FakeStore(t, srv, "", map[string]string{
		"AWS_REQUEST_CHECKSUM_CALCULATION": "when_supported",
		"AWS_RESPONSE_CHECKSUM_VALIDATION": "when_supported",
	})
	if err := supSt.Put(t.Context(), backupfmt.MarkerKey(), []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if _, err := supSt.Get(t.Context(), backupfmt.MarkerKey()); err != nil {
		t.Fatal(err)
	}
	reqs = srv.Requests()
	if len(reqs) != 2 {
		t.Fatalf("got %d requests, want 2", len(reqs))
	}
	if !hasPutChecksum(reqs[0].Header) {
		t.Fatalf("when_supported Put omitted checksum headers: %v", reqs[0].Header)
	}
	if reqs[1].Header.Get("X-Amz-Checksum-Mode") != "ENABLED" {
		t.Fatalf("when_supported Get X-Amz-Checksum-Mode = %q, want ENABLED", reqs[1].Header.Get("X-Amz-Checksum-Mode"))
	}
}
