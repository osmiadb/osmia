package objstore_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

// TestSkipTo verifies SkipTo starts strictly after the given name across mem,
// file://, and S3 with small pages, both when the name has no object and when
// an object with that exact name exists.
func TestSkipTo(t *testing.T) {
	srv := s3fake.New(s3fake.Options{Bucket: "skip", MaxListKeys: 2})
	t.Cleanup(srv.Close)
	s3 := openS3FakeStore(t, srv, "p", nil)
	file, err := objstore.Open(t.Context(), "file://"+t.TempDir(), objstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })

	history := func(b byte) backupfmt.HistoryRef {
		raw := make([]byte, ids.HistoryIDSize)
		raw[0] = b
		hid, err := ids.HistoryIDFromBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		return backupfmt.HistoryRef{Index: 7, ID: hid}
	}

	for name, st := range map[string]objstore.Store{"mem": objstore.NewMem(), "file": file, "s3": s3} {
		var wantAfterGap, wantAfterExact []string
		var exactKey backupfmt.ObjectKey
		for _, b := range []byte{1, 2, 3} {
			for seq := range uint64(5) {
				key, err := backupfmt.CommitKey(history(b), backupfmt.CommitSeq(seq+1))
				if err != nil {
					t.Fatal(err)
				}
				if err := st.PutExclusive(t.Context(), key, []byte("c")); err != nil {
					t.Fatal(err)
				}
				if b == 3 {
					wantAfterGap = append(wantAfterGap, key.String())
					if seq == 1 {
						exactKey = key
					} else if seq > 1 {
						wantAfterExact = append(wantAfterExact, key.String())
					}
				}
			}
		}
		listFrom := func(after string) []string {
			var got []string
			for cursor := opt.Some(objstore.SkipTo(after)); cursor.IsSome(); {
				page, err := st.ListPage(t.Context(), backupfmt.HistoryIndexPrefix(7), cursor, 2)
				if err != nil {
					t.Fatal(err)
				}
				for _, o := range page.Objects {
					got = append(got, o.Key.String())
				}
				cursor = page.NextCursor
			}
			return got
		}
		if got := listFrom(backupfmt.AfterHistory(history(2))); !slices.Equal(got, wantAfterGap) {
			t.Errorf("%s (nonexistent name): got %v, want %v", name, got, wantAfterGap)
		}
		if got := listFrom(exactKey.String()); !slices.Equal(got, wantAfterExact) {
			t.Errorf("%s (existing name %s): got %v, want %v", name, exactKey.String(), got, wantAfterExact)
		}
	}
}

func TestName(t *testing.T) {
	env := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}
	mustName := func(raw string, lookup func(string) (string, bool)) string {
		t.Helper()
		got, err := objstore.Name(raw, lookup)
		if err != nil {
			t.Fatalf("Name(%q): %v", raw, err)
		}
		return got
	}

	// file:// normalization.
	if a, b, c := mustName("file:///var/backups/", nil), mustName("file:///var/backups", nil), mustName("file://localhost/var/backups", nil); a != b || b != c || a != "file:///var/backups" {
		t.Errorf("file names = %q, %q, %q; want file:///var/backups", a, b, c)
	}
	if root := mustName("file:///", nil); root != "file:///" {
		t.Errorf("root file name = %q, want file:///", root)
	}

	// s3:// trailing slash, endpoint, region, and credentials omission.
	baseA := mustName("s3://my-bucket", env(map[string]string{
		"AWS_ENDPOINT_URL_S3":   "http://127.0.0.1:9000/",
		"AWS_REGION":            "us-east-1",
		"AWS_ACCESS_KEY_ID":     "AKIASECRET1",
		"AWS_SECRET_ACCESS_KEY": "SECRETVAL1",
		"AWS_SESSION_TOKEN":     "TOK1",
	}))
	baseB := mustName("s3://my-bucket/", env(map[string]string{
		"AWS_ENDPOINT_URL":      "http://127.0.0.1:9000",
		"AWS_DEFAULT_REGION":    "us-east-1",
		"AWS_ACCESS_KEY_ID":     "AKIASECRET2",
		"AWS_SECRET_ACCESS_KEY": "SECRETVAL2",
	}))
	if baseA != baseB {
		t.Errorf("equivalent s3 names differ: %q vs %q", baseA, baseB)
	}
	for _, secret := range []string{"AKIASECRET1", "SECRETVAL1", "TOK1", "AKIASECRET2", "SECRETVAL2"} {
		if strings.Contains(baseA, secret) {
			t.Errorf("Name leaked credential %q in %q", secret, baseA)
		}
	}
	if strings.HasSuffix(baseA, "/") {
		t.Errorf("s3 Name has trailing slash: %q", baseA)
	}

	pfxA := mustName("s3://my-bucket/pfx", nil)
	pfxB := mustName("s3://my-bucket/pfx/", nil)
	if pfxA != pfxB || pfxA != "s3://my-bucket/pfx" {
		t.Errorf("prefix names = %q, %q; want s3://my-bucket/pfx", pfxA, pfxB)
	}

	otherRegion := mustName("s3://my-bucket/", env(map[string]string{
		"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000",
		"AWS_REGION":          "eu-west-1",
	}))
	if otherRegion == baseA {
		t.Errorf("different regions produced same Name %q", otherRegion)
	}
	otherEndpoint := mustName("s3://my-bucket/", env(map[string]string{
		"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9001",
		"AWS_REGION":          "us-east-1",
	}))
	if otherEndpoint == baseA {
		t.Errorf("different endpoints produced same Name %q", otherEndpoint)
	}

	if _, err := objstore.Name("ftp://secret:pass@host/path", nil); err == nil || strings.Contains(err.Error(), "pass") {
		t.Errorf("invalid URL err = %v, want sanitized error", err)
	}
	if _, err := objstore.Name("s3://my-bucket", env(map[string]string{"AWS_ENDPOINT_URL_S3": "ftp://bad"})); err == nil {
		t.Error("invalid endpoint succeeded")
	}
}
