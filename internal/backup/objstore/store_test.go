package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func testDest(t *testing.T) (backupfmt.DestinationID, backupfmt.HistoryRef) {
	t.Helper()
	dest, err := backupfmt.ParseDestinationID("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	hid, err := ids.HistoryIDFromBytes(bytes.Repeat([]byte{0x11}, ids.HistoryIDSize))
	if err != nil {
		t.Fatal(err)
	}
	return dest, backupfmt.HistoryRef{Index: 1, ID: hid}
}

func testBlobKey(t *testing.T, shard ids.ShardID, label string) backupfmt.ObjectKey {
	t.Helper()
	dest, hist := testDest(t)
	sum := sha256.Sum256([]byte(label))
	k, err := backupfmt.FileKey(dest, hist, 1, shard, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func testWalKey(t *testing.T, shard ids.ShardID, first, last logentry.LSN) backupfmt.ObjectKey {
	t.Helper()
	dest, hist := testDest(t)
	_ = shard
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d-%d", first, last)))
	k, err := backupfmt.WALKey(dest, hist, backupfmt.CommitSeq(last), 1, backupfmt.ObjectSeq(first), sum)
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

	// PutExclusiveOnce is the same create.
	once := testWalKey(t, "meta", 90, 99)
	if err := st.PutExclusiveOnce(ctx, marker, []byte("second")); !errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatalf("PutExclusiveOnce of an object that exists = %v, want ErrAlreadyExists", err)
	}
	if err := st.PutExclusiveOnce(ctx, once, []byte("once")); err != nil {
		t.Fatalf("PutExclusiveOnce: %v", err)
	}
	if got, err := st.Get(ctx, once); err != nil || string(got) != "once" {
		t.Fatalf("Get after PutExclusiveOnce = %q, %v; want once", got, err)
	}
	if err := st.Delete(ctx, once); err != nil {
		t.Fatal(err)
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
	metaPrefix := path.Dir(blobA.String()) + "/"
	metaObjs, err := st.List(ctx, metaPrefix)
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
	listedBefore, err := st.List(ctx, metaPrefix)
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range listedBefore {
		if obj.Key == mpKey {
			t.Fatalf("List exposed unfinished multipart object %q", mpKey)
		}
	}
	part1 := bytes.Repeat([]byte("a"), 5<<20)
	if _, err := st.UploadPart(ctx, up, 2, []byte("world!")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UploadPart(ctx, up, 1, []byte("stale-")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UploadPart(ctx, up, 1, part1); err != nil {
		t.Fatal(err)
	}
	resumedParts, err := st.ListUploadedParts(ctx, up)
	if err != nil {
		t.Fatal(err)
	}
	if len(resumedParts) != 2 || resumedParts[0].PartNumber != 1 || resumedParts[1].PartNumber != 2 {
		t.Fatalf("ListUploadedParts = %+v, want parts 1 and 2", resumedParts)
	}
	inc, err := st.ListIncomplete(ctx, metaPrefix)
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
	if err != nil || len(assembled) != len(part1)+len("world!") || !bytes.HasPrefix(assembled, part1) || !bytes.HasSuffix(assembled, []byte("world!")) {
		t.Fatalf("Get multipart len=%d err=%v; want %d bytes matching part1+world!", len(assembled), err, len(part1)+len("world!"))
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
	incAbort, err := st.ListIncomplete(ctx, path.Dir(abortKey.String())+"/")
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

func TestMultipartPartSizeParityAcrossStores(t *testing.T) {
	openStores := func(t *testing.T) []struct {
		name string
		st   objstore.Store
	} {
		m := objstore.NewMem()
		t.Cleanup(func() { _ = m.Close() })
		fileDir := t.TempDir()
		fs, err := objstore.Open(t.Context(), "file://"+fileDir, objstore.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fs.Close() })
		srv := s3fake.New(s3fake.Options{Bucket: "bk"})
		t.Cleanup(srv.Close)
		s3st := openS3FakeStore(t, srv, "", nil)
		return []struct {
			name string
			st   objstore.Store
		}{
			{"mem", m},
			{"file", fs},
			{"s3", s3st},
		}
	}

	tooBig := make([]byte, objstore.MinMultipartPartSize+1)
	for _, tc := range openStores(t) {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			key := testBlobKey(t, "meta", "size-parity")
			up, err := tc.st.StartMultipart(ctx, key, 20<<20)
			if err != nil {
				t.Fatal(err)
			}
			// PartSize+1 must be rejected by UploadPart on every store.
			if _, err := tc.st.UploadPart(ctx, up, 1, tooBig); err == nil {
				t.Fatalf("UploadPart(PartSize+1) unexpectedly succeeded")
			}
			// Non-final part smaller than 5 MiB must be rejected on CompleteMultipart.
			p1, err := tc.st.UploadPart(ctx, up, 1, []byte("small"))
			if err != nil {
				t.Fatal(err)
			}
			p2, err := tc.st.UploadPart(ctx, up, 2, []byte("tail"))
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.st.CompleteMultipart(ctx, up, []objstore.CompletedPart{p1, p2}); err == nil {
				t.Fatalf("CompleteMultipart with tiny non-final part unexpectedly succeeded")
			}
		})
	}
}

func TestFileStoreUploadPartStaleTmpRetryAndPayloadCorruption(t *testing.T) {
	dir := t.TempDir()
	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctx := t.Context()
	key := testBlobKey(t, "meta", "stale-tmp")
	up, err := st.StartMultipart(ctx, key, 20<<20)
	if err != nil {
		t.Fatal(err)
	}
	upDir := filepath.Join(dir, ".tmp", string(up.UploadID))
	if err := os.WriteFile(filepath.Join(upDir, "part-00001.tmp"), []byte("crash-remnant"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upDir, "part-00002.deadbeef.tmp"), []byte("old-attempt"), 0o600); err != nil {
		t.Fatal(err)
	}

	part1 := bytes.Repeat([]byte("p"), 5<<20)
	p1, err := st.UploadPart(ctx, up, 1, part1)
	if err != nil {
		t.Fatalf("UploadPart retry with stale .tmp failed: %v", err)
	}
	p2, err := st.UploadPart(ctx, up, 2, []byte("tail"))
	if err != nil {
		t.Fatalf("UploadPart part 2 failed: %v", err)
	}
	listed, err := st.ListUploadedParts(ctx, up)
	if err != nil || len(listed) != 2 {
		t.Fatalf("ListUploadedParts = %+v, %v; want 2 parts", listed, err)
	}
	if err := st.CompleteMultipart(ctx, up, []objstore.CompletedPart{p1, p2}); err != nil {
		t.Fatalf("CompleteMultipart: %v", err)
	}
	got, err := st.Get(ctx, key)
	if err != nil || len(got) != len(part1)+len("tail") || !bytes.HasPrefix(got, part1) || !bytes.HasSuffix(got, []byte("tail")) {
		t.Fatalf("Get assembled len=%d err=%v, want exact bytes", len(got), err)
	}
	if _, err := os.Stat(upDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("upload dir still exists after complete: %v", err)
	}

	// Flipping a payload byte after the 32-byte SHA-256 header must fail CompleteMultipart.
	corruptKey := testBlobKey(t, "meta", "corrupt-part")
	up2, err := st.StartMultipart(ctx, corruptKey, 10<<20)
	if err != nil {
		t.Fatal(err)
	}
	cp1, err := st.UploadPart(ctx, up2, 1, []byte("intact-payload"))
	if err != nil {
		t.Fatal(err)
	}
	partPath := filepath.Join(dir, ".tmp", string(up2.UploadID), "part-00001")
	raw, err := os.ReadFile(partPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(partPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteMultipart(ctx, up2, []objstore.CompletedPart{cp1}); err == nil {
		t.Fatal("CompleteMultipart succeeded despite corrupted part payload")
	}
	if _, err := st.Get(ctx, corruptKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("corrupted object published: %v", err)
	}
}

type failCloseFS struct {
	vfs.FS
	closeErr error
}

func (f failCloseFS) OpenRoot(dir string) (vfs.Root, error) {
	r, err := f.FS.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return failCloseRoot{Root: r, closeErr: f.closeErr}, nil
}

type failCloseRoot struct {
	vfs.Root
	closeErr error
}

func (r failCloseRoot) Close() error {
	_ = r.Root.Close()
	return r.closeErr
}

func TestFileStoreOpenAndCloseOpNames(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	_, err := objstore.Open(t.Context(), "file://"+missing, objstore.Options{})
	se, ok := errors.AsType[*objstore.StoreError](err)
	if !ok || se.Op != objstore.OpOpen {
		t.Fatalf("Open nonexistent err = %v (%T), want *StoreError with OpOpen", err, err)
	}

	m := vfs.NewMem()
	if err := vfs.MkdirAll(m, "/backup"); err != nil {
		t.Fatal(err)
	}
	st, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{
		FS: failCloseFS{FS: m, closeErr: errors.New("close failed")},
	})
	if err != nil {
		t.Fatal(err)
	}
	cerr := st.Close()
	cse, ok := errors.AsType[*objstore.StoreError](cerr)
	if !ok || cse.Op != objstore.OpClose {
		t.Fatalf("Close error = %v (%T), want *StoreError with OpClose", cerr, cerr)
	}
}

func TestFileStoreCleanupStagedTempFiles(t *testing.T) {
	dir := t.TempDir()
	st, err := objstore.Open(t.Context(), "file://"+dir, objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	dest, hist := testDest(t)
	key, err := backupfmt.CommitKey(dest, hist, 1)
	if err != nil {
		t.Fatal(err)
	}
	tmpDir := filepath.Join(dir, ".tmp")
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		t.Fatal(err)
	}
	staged := filepath.Join(tmpDir, "p.0123456789abcdef."+strings.ReplaceAll(key.String(), "/", ","))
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
	if err != nil || len(inc) != 1 || inc[0].Key != key {
		t.Fatalf("ListIncomplete = %+v, %v; want 1 entry of %s", inc, err, key)
	}
	if err := st.AbortIncomplete(t.Context(), inc[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(staged); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staged temp file still exists: %v", err)
	}
}

// longestKeys returns the longest key of each kind that the key constructors
// make.
func longestKeys(t *testing.T) []backupfmt.ObjectKey {
	t.Helper()
	dest, err := backupfmt.ParseDestinationID(strings.Repeat("f", 32))
	if err != nil {
		t.Fatal(err)
	}
	hid, err := ids.HistoryIDFromBytes(bytes.Repeat([]byte{0xff}, ids.HistoryIDSize))
	if err != nil {
		t.Fatal(err)
	}
	hist := backupfmt.HistoryRef{Index: math.MaxUint64, ID: hid}
	shard := ids.ShardID("shard_18446744073709551615")
	sum := sha256.Sum256([]byte("longest"))
	must := func(k backupfmt.ObjectKey, err error) backupfmt.ObjectKey {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	return []backupfmt.ObjectKey{
		must(backupfmt.ItemKey(math.MaxUint64, dest)),
		must(backupfmt.CommitKey(dest, hist, math.MaxUint64)),
		must(backupfmt.WALKey(dest, hist, math.MaxUint64, math.MaxUint64, math.MaxUint64, sum)),
		must(backupfmt.FileKey(dest, hist, math.MaxUint64, shard, math.MaxUint64, sum)),
	}
}

func TestFileStoreWritesTheLongestKeys(t *testing.T) {
	st, err := objstore.Open(t.Context(), "file://"+t.TempDir(), objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	data := []byte("data")

	for _, key := range longestKeys(t) {
		if err := st.PutExclusive(t.Context(), key, data); err != nil {
			t.Fatalf("PutExclusive(%s): %v", key, err)
		}
		if err := st.Put(t.Context(), key, data); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
		if err := st.Delete(t.Context(), key); err != nil {
			t.Fatalf("Delete(%s): %v", key, err)
		}
		up, err := st.StartMultipart(t.Context(), key, int64(len(data)))
		if err != nil {
			t.Fatalf("StartMultipart(%s): %v", key, err)
		}
		part, err := st.UploadPart(t.Context(), up, 1, data)
		if err != nil {
			t.Fatalf("UploadPart(%s): %v", key, err)
		}
		inc, err := st.ListIncomplete(t.Context(), key.String())
		if err != nil || len(inc) != 1 || inc[0].Key != key || inc[0].UploadID != up.UploadID {
			t.Fatalf("ListIncomplete(%s) = %+v, %v; want upload %s", key, inc, err, up.UploadID)
		}
		if err := st.CompleteMultipart(t.Context(), up, []objstore.CompletedPart{part}); err != nil {
			t.Fatalf("CompleteMultipart(%s): %v", key, err)
		}
		if got, err := st.Get(t.Context(), key); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("Get(%s) = %q, %v; want %q", key, got, err, data)
		}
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

func TestListPageBoundsAndPaginationContract(t *testing.T) {
	ctx := t.Context()
	m := objstore.NewMem()
	t.Cleanup(func() { _ = m.Close() })

	const total = objstore.MaxListPageSize + 5
	for i := range total {
		k := testWalKey(t, "meta", logentry.LSN(i+1), logentry.LSN(i+1))
		if err := m.Put(ctx, k, []byte("w")); err != nil {
			t.Fatal(err)
		}
	}
	dest, hist := testDest(t)
	walPrefix := backupfmt.WALPrefix(dest, hist)
	destPrefix := backupfmt.DestinationPrefix(dest)
	if _, err := m.ListPage(ctx, walPrefix, opt.None[objstore.PageCursor](), -1); err == nil {
		t.Fatal("ListPage(-1) succeeded, want error")
	}
	if _, err := m.ListPage(ctx, walPrefix, opt.Some(objstore.PageCursor("")), 10); err == nil {
		t.Fatal("ListPage(Some(empty cursor)) succeeded, want error")
	}
	// maxKeys > MaxListPageSize must be capped to MaxListPageSize (1,000).
	p1, err := m.ListPage(ctx, walPrefix, opt.None[objstore.PageCursor](), 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(p1.Objects) != objstore.MaxListPageSize || !p1.NextCursor.IsSome() {
		t.Fatalf("page 1 len=%d next=%v, want len=%d and Some cursor", len(p1.Objects), p1.NextCursor, objstore.MaxListPageSize)
	}
	p2, err := m.ListPage(ctx, walPrefix, p1.NextCursor, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Objects) != 5 || p2.NextCursor.IsSome() {
		t.Fatalf("page 2 len=%d next=%v, want len=5 and None cursor", len(p2.Objects), p2.NextCursor)
	}

	// Verify ListIncompletePage pagination across file:// and mem.
	fdir := filepath.Join(t.TempDir(), "b")
	if err := os.MkdirAll(fdir, 0o700); err != nil {
		t.Fatal(err)
	}
	fst, err := objstore.Open(ctx, "file://"+fdir, objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fst.Close() })
	for _, st := range []objstore.Store{m, fst} {
		for i := range 3 {
			k := testBlobKey(t, "meta", "inc-"+string(rune('0'+i)))
			if _, err := st.StartMultipart(ctx, k, 10<<20); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := st.ListIncompletePage(ctx, destPrefix, opt.Some(objstore.PageCursor("")), 2); err == nil {
			t.Fatal("ListIncompletePage(Some(empty cursor)) succeeded, want error")
		}
		var got []objstore.IncompleteUpload
		var cursor opt.Val[objstore.PageCursor]
		pages := 0
		for {
			pg, err := st.ListIncompletePage(ctx, destPrefix, cursor, 2)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, pg.Uploads...)
			pages++
			if !pg.NextCursor.IsSome() {
				break
			}
			cursor = pg.NextCursor
		}
		if len(got) != 3 || pages != 2 {
			t.Fatalf("paginated ListIncompletePage got=%d pages=%d, want 3 and 2", len(got), pages)
		}
	}
}
