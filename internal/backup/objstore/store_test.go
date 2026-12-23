package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func testBlobKey(t *testing.T, shard ids.ShardID, label string) backupfmt.ObjectKey {
	t.Helper()
	sum := sha256.Sum256([]byte(label))
	k, err := backupfmt.ObjectBlobKey(shard, sum)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func testWalKey(t *testing.T, shard ids.ShardID, first, last logentry.LSN) backupfmt.ObjectKey {
	t.Helper()
	k, err := backupfmt.WalSegmentKey(shard, first, last)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}
}

func openS3FakeStore(t *testing.T, srv *s3fake.Server, prefix string, extra map[string]string) objstore.Store {
	t.Helper()
	env := map[string]string{
		"AWS_REGION":            "us-east-1",
		"AWS_ACCESS_KEY_ID":     "test-access",
		"AWS_SECRET_ACCESS_KEY": "test-secret",
		"AWS_ENDPOINT_URL_S3":   srv.URL(),
	}
	for k, v := range extra {
		env[k] = v
	}
	rawURL := "s3://" + srv.Bucket()
	if prefix != "" {
		rawURL += "/" + prefix
	}
	st, err := objstore.Open(t.Context(), rawURL, objstore.Options{
		LookupEnv:  mapLookup(env),
		Transport:  srv.Transport(),
		IsolateEnv: true,
	})
	if err != nil {
		t.Fatalf("Open(%q): %v", rawURL, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func runStoreContract(t *testing.T, st objstore.Store) {
	t.Helper()
	ctx := t.Context()

	marker := backupfmt.MarkerKey()
	blobA := testBlobKey(t, "meta", "blob-a")
	blobB := testBlobKey(t, "meta", "blob-b")
	walA := testWalKey(t, "meta", 1, 10)
	shard1Blob := testBlobKey(t, "shard_1", "blob-s1")

	// Missing object returns ErrNotFound.
	if _, err := st.Get(ctx, marker); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Get missing = %v, want ErrNotFound", err)
	}
	if _, err := st.GetRange(ctx, marker, 0, 32); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("GetRange missing = %v, want ErrNotFound", err)
	}

	// PutExclusive succeeds once and rejects overwrite without altering bytes.
	if err := st.PutExclusive(ctx, marker, []byte("first")); err != nil {
		t.Fatalf("first PutExclusive: %v", err)
	}
	if err := st.PutExclusive(ctx, marker, []byte("second")); !errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatalf("second PutExclusive = %v, want ErrAlreadyExists", err)
	}
	got, err := st.Get(ctx, marker)
	if err != nil || string(got) != "first" {
		t.Fatalf("Get marker = %q, %v; want first", got, err)
	}

	// Put replaces existing objects and GetRange reads the 32-byte envelope header.
	var dbIDBytes [16]byte
	dbIDBytes[0] = 0x42
	dbIDBytes[6] = 0x40
	dbIDBytes[8] = 0x80
	dbID, err := ids.DatabaseIDFromBytes(dbIDBytes[:])
	if err != nil {
		t.Fatal(err)
	}
	envBytes, err := backupfmt.EncodeEnvelope(dbID, []byte("envelope-payload-0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put(ctx, blobA, []byte("old")); err != nil {
		t.Fatalf("Put blobA old: %v", err)
	}
	if err := st.Put(ctx, blobA, envBytes); err != nil {
		t.Fatalf("Put blobA overwrite: %v", err)
	}
	hdrBytes, err := st.GetRange(ctx, blobA, 0, backupfmt.EnvelopeHeaderSize)
	if err != nil {
		t.Fatalf("GetRange header: %v", err)
	}
	hdr, err := backupfmt.DecodeEnvelopeHeader(hdrBytes)
	if err != nil {
		t.Fatalf("DecodeEnvelopeHeader: %v", err)
	}
	if hdr.DatabaseID != dbID {
		t.Fatalf("header dbID = %v, want %v", hdr.DatabaseID, dbID)
	}
	mid, err := st.GetRange(ctx, blobA, backupfmt.EnvelopeHeaderSize, 8)
	if err != nil || string(mid) != "envelope" {
		t.Fatalf("GetRange middle = %q, %v; want envelope", mid, err)
	}
	past, err := st.GetRange(ctx, blobA, int64(len(envBytes)+10), 16)
	if err != nil || len(past) != 0 {
		t.Fatalf("GetRange past EOF = %q, %v; want empty", past, err)
	}
	zero, err := st.GetRange(ctx, blobA, 0, 0)
	if err != nil || len(zero) != 0 {
		t.Fatalf("GetRange n=0 = %q, %v; want empty", zero, err)
	}
	if _, err := st.GetRange(ctx, blobA, -1, 1); err == nil {
		t.Fatalf("GetRange negative offset succeeded")
	}

	// Put remaining keys and verify List filtering and sorting.
	if err := st.Put(ctx, blobB, []byte("bb")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(ctx, walA, []byte("wal")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put(ctx, shard1Blob, []byte("s1")); err != nil {
		t.Fatal(err)
	}
	metaObjs, err := st.List(ctx, "shards/meta/objects/")
	if err != nil {
		t.Fatal(err)
	}
	wantMeta := []string{blobA.String(), blobB.String()}
	slices.Sort(wantMeta)
	gotMeta := make([]string, len(metaObjs))
	for i, obj := range metaObjs {
		gotMeta[i] = obj.Key.String()
	}
	if !slices.Equal(gotMeta, wantMeta) {
		t.Fatalf("List meta/objects = %q, want %q", gotMeta, wantMeta)
	}

	// Delete removes existing object and is idempotent when missing.
	if err := st.Delete(ctx, blobB); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(ctx, blobB); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
	if _, err := st.Get(ctx, blobB); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Get deleted = %v, want ErrNotFound", err)
	}

	// Resumable multipart upload: upload parts out of order, replace one, list to resume, complete.
	mpKey := testBlobKey(t, "meta", "multipart-final")
	up, err := st.StartMultipart(ctx, mpKey, 25<<20)
	if err != nil {
		t.Fatal(err)
	}
	if up.PartSize != objstore.MinMultipartPartSize {
		t.Fatalf("PartSize = %d, want %d", up.PartSize, objstore.MinMultipartPartSize)
	}
	// List must not expose unfinished multipart uploads.
	listedBefore, err := st.List(ctx, "shards/meta/objects/")
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range listedBefore {
		if obj.Key == mpKey {
			t.Fatalf("List exposed unfinished multipart object %q", mpKey)
		}
	}
	if _, err := st.UploadPart(ctx, up, 2, []byte("world!")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UploadPart(ctx, up, 1, []byte("stale-")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UploadPart(ctx, up, 1, []byte("hello-")); err != nil {
		t.Fatal(err)
	}
	resumedParts, err := st.ListUploadedParts(ctx, up)
	if err != nil {
		t.Fatal(err)
	}
	if len(resumedParts) != 2 || resumedParts[0].PartNumber != 1 || resumedParts[1].PartNumber != 2 {
		t.Fatalf("ListUploadedParts = %+v, want parts 1 and 2", resumedParts)
	}
	inc, err := st.ListIncomplete(ctx, "shards/meta/objects/")
	if err != nil {
		t.Fatal(err)
	}
	if len(inc) != 1 || inc[0].Key != mpKey || inc[0].UploadID != up.UploadID {
		t.Fatalf("ListIncomplete = %+v, want [%v]", inc, up.UploadID)
	}
	if err := st.CompleteMultipart(ctx, up, resumedParts); err != nil {
		t.Fatal(err)
	}
	assembled, err := st.Get(ctx, mpKey)
	if err != nil || string(assembled) != "hello-world!" {
		t.Fatalf("Get multipart = %q, %v; want hello-world!", assembled, err)
	}
	incAfter, err := st.ListIncomplete(ctx, "")
	if err != nil || len(incAfter) != 0 {
		t.Fatalf("ListIncomplete after complete = %+v, %v; want empty", incAfter, err)
	}

	// Abort unfinished upload and confirm idempotent second abort.
	abortKey := testBlobKey(t, "shard_1", "aborted")
	upAbort, err := st.StartMultipart(ctx, abortKey, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UploadPart(ctx, upAbort, 1, []byte("partial")); err != nil {
		t.Fatal(err)
	}
	incAbort, err := st.ListIncomplete(ctx, "shards/shard_1/")
	if err != nil || len(incAbort) != 1 {
		t.Fatalf("ListIncomplete before abort = %+v, %v; want 1 entry", incAbort, err)
	}
	if err := st.AbortIncomplete(ctx, incAbort[0]); err != nil {
		t.Fatal(err)
	}
	if err := st.AbortIncomplete(ctx, incAbort[0]); err != nil {
		t.Fatalf("second AbortIncomplete: %v", err)
	}
	incAbortAfter, err := st.ListIncomplete(ctx, "")
	if err != nil || len(incAbortAfter) != 0 {
		t.Fatalf("ListIncomplete after abort = %+v, %v; want empty", incAbortAfter, err)
	}
}

func TestStoreContractMatrixRelease(t *testing.T) {
	t.Run("mem", func(t *testing.T) {
		m := objstore.NewMem()
		t.Cleanup(func() { _ = m.Close() })
		runStoreContract(t, m)
	})
	t.Run("file_watch_os", func(t *testing.T) {
		dir := t.TempDir()
		w := vfs.NewWatch(vfs.OS{}, vfs.StallLimit, clock.Monotonic, func(error) {})
		t.Cleanup(w.Close)
		st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{FS: w})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		runStoreContract(t, st)
	})
	t.Run("file_vfs_mem", func(t *testing.T) {
		m := vfs.NewMem()
		if err := vfs.MkdirAll(m, "/backup"); err != nil {
			t.Fatal(err)
		}
		st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: m})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		runStoreContract(t, st)
	})
	t.Run("s3_path_style", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "test-bucket", MaxListKeys: 2, MaxListParts: 1, MaxListUploads: 1})
		t.Cleanup(srv.Close)
		st := openS3FakeStore(t, srv, "prod", map[string]string{"AWS_S3_USE_PATH_STYLE": "true"})
		runStoreContract(t, st)
		for _, req := range srv.Requests() {
			if req.Routing != s3fake.RoutingPathStyle {
				t.Fatalf("expected path-style request, got %+v", req)
			}
		}
	})
	t.Run("s3_virtual_hosted", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "test-bucket", MaxListKeys: 2, MaxListParts: 1, MaxListUploads: 1})
		t.Cleanup(srv.Close)
		st := openS3FakeStore(t, srv, "", map[string]string{
			"AWS_ENDPOINT_URL_S3":   "http://s3.example.test",
			"AWS_S3_USE_PATH_STYLE": "false",
		})
		runStoreContract(t, st)
		for _, req := range srv.Requests() {
			if req.Routing != s3fake.RoutingVirtualHosted {
				t.Fatalf("expected virtual-hosted request, got %+v", req)
			}
		}
	})
}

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
		{"409_exists", s3fake.Conditional409, true, objstore.ErrAlreadyExists, http.StatusConflict},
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

	st := openS3FakeStore(t, srv, "", map[string]string{
		"AWS_REGION":            "us-west-2",
		"AWS_ACCESS_KEY_ID":     "GOODKEY",
		"AWS_SECRET_ACCESS_KEY": "GOODSECRET",
	})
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
}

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
	err = st.Put(t.Context(), backupfmt.MarkerKey(), []byte("x"))
	if err == nil {
		t.Fatal("expected error on 403")
	}
	if strings.Contains(err.Error(), "secret-xml-detail-XYZ987") || strings.Contains(err.Error(), srv.URL()) {
		t.Fatalf("StoreError leaked backend detail or URL: %v", err)
	}
	se, ok := errors.AsType[*objstore.StoreError](err)
	if !ok {
		t.Fatalf("err type = %T, want *StoreError", err)
	}
	if status, ok := se.StatusCode.Get(); !ok || status != http.StatusForbidden {
		t.Fatalf("StatusCode = %v (ok=%t), want 403", status, ok)
	}

	// Connection reset maps to ErrUnreachable.
	srv.SetFault(func(*http.Request) s3fake.FaultAction {
		return s3fake.FaultAction{CloseConn: true}
	})
	if _, err := st.Get(t.Context(), backupfmt.MarkerKey()); !errors.Is(err, objstore.ErrUnreachable) {
		t.Fatalf("Get on closed conn = %v, want ErrUnreachable", err)
	}
}

func TestFileStoreCleanupStagedTempFiles(t *testing.T) {
	dir := t.TempDir()
	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	marker := backupfmt.MarkerKey()
	enc := base64.RawURLEncoding.EncodeToString([]byte(marker.String()))
	tmpDir := filepath.Join(dir, ".tmp")
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(tmpDir, "p.0123456789abcdef."+enc)
	if err := os.WriteFile(staged, []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}

	// List must exclude staged temp files.
	objs, err := st.List(t.Context(), "")
	if err != nil || len(objs) != 0 {
		t.Fatalf("List = %+v, %v; want empty", objs, err)
	}
	// ListIncomplete discovers staged temp files and AbortIncomplete removes them.
	inc, err := st.ListIncomplete(t.Context(), "")
	if err != nil || len(inc) != 1 || inc[0].Key != marker {
		t.Fatalf("ListIncomplete = %+v, %v; want 1 marker entry", inc, err)
	}
	if err := st.AbortIncomplete(t.Context(), inc[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(staged); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged temp file still exists: %v", err)
	}
}

func TestMultipartPartSizeBounds(t *testing.T) {
	cases := []struct {
		size int64
		want int64
	}{
		{0, 8 << 20},
		{1, 8 << 20},
		{8 << 20, 8 << 20},
		{10_000 * (8 << 20), 8 << 20},
		{10_000*(8<<20) + 1, (8 << 20) + 1},
		{5 << 40, ((5 << 40) + 9999) / 10_000},
	}
	for _, tc := range cases {
		got, err := objstore.MultipartPartSize(tc.size)
		if err != nil || got != tc.want {
			t.Errorf("MultipartPartSize(%d) = %d, %v; want %d", tc.size, got, err, tc.want)
		}
		if tc.size > 0 && (tc.size+got-1)/got > objstore.MaxMultipartParts {
			t.Errorf("part size %d for size %d exceeds %d parts", got, tc.size, objstore.MaxMultipartParts)
		}
	}
	if _, err := objstore.MultipartPartSize(-1); err == nil {
		t.Error("MultipartPartSize(-1) succeeded")
	}
}

func TestContextCancellationAndMemConditionalUnsupported(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m := objstore.NewMem()
	t.Cleanup(func() { _ = m.Close() })
	if err := m.Put(ctx, backupfmt.MarkerKey(), []byte("x")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Put = %v, want context.Canceled", err)
	}
	m.SetConditionalCreateUnsupported(true)
	if err := m.PutExclusive(t.Context(), backupfmt.MarkerKey(), []byte("x")); !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		t.Fatalf("unsupported PutExclusive = %v, want ErrConditionalCreateUnsupported", err)
	}
	m.SetConditionalCreateUnsupported(false)
	// Ensure Get returns a copy so caller mutations do not corrupt store state.
	if err := m.Put(t.Context(), backupfmt.MarkerKey(), []byte("abc")); err != nil {
		t.Fatal(err)
	}
	b, err := m.Get(t.Context(), backupfmt.MarkerKey())
	if err != nil {
		t.Fatal(err)
	}
	b[0] = 'Z'
	b2, err := m.Get(t.Context(), backupfmt.MarkerKey())
	if err != nil || !bytes.Equal(b2, []byte("abc")) {
		t.Fatalf("Get mutated store state: %q", b2)
	}
}
