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

	destRaw := make([]byte, backupfmt.DestinationIDSize)
	destRaw[0] = 0x11
	dest, err := backupfmt.DestinationIDFromBytes(destRaw)
	if err != nil {
		t.Fatal(err)
	}
	otherRaw := make([]byte, backupfmt.DestinationIDSize)
	otherRaw[0] = 0x22
	otherDest, err := backupfmt.DestinationIDFromBytes(otherRaw)
	if err != nil {
		t.Fatal(err)
	}

	for name, st := range map[string]objstore.Store{"mem": objstore.NewMem(), "file": file, "s3": s3} {
		// Plant an object under another DestinationID at the same history index
		// to verify HistoryIndexPrefix stays scoped to dest.
		otherKey, err := backupfmt.CommitKey(otherDest, history(1), 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.PutExclusive(t.Context(), otherKey, []byte("other")); err != nil {
			t.Fatal(err)
		}
		var wantAfterGap, wantAfterExact []string
		var exactKey backupfmt.ObjectKey
		for _, b := range []byte{1, 2, 3} {
			for seq := range uint64(5) {
				key, err := backupfmt.CommitKey(dest, history(b), backupfmt.CommitSeq(seq+1))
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
				page, err := st.ListPage(t.Context(), backupfmt.HistoryIndexPrefix(dest, 7), cursor, 2)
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
		if got := listFrom(backupfmt.AfterHistory(dest, history(2))); !slices.Equal(got, wantAfterGap) {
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
	if a, b, c := mustName("file:///var/backups/", nil), mustName("file:///var/backups", nil), mustName("file://localhost/var/backups", nil); a != b || b != c || a != `file dir="/var/backups"` {
		t.Errorf("file names = %q, %q, %q; want file dir=\"/var/backups\"", a, b, c)
	}
	if root := mustName("file:///", nil); root != `file dir="/"` {
		t.Errorf("root file name = %q, want file dir=\"/\"", root)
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

	pfxA := mustName("s3://b/prod", nil)
	pfxB := mustName("s3://b/prod/", nil)
	if pfxA != pfxB || pfxA != `s3 bucket="b" prefix="prod/" endpoint="" region=""` {
		t.Errorf("prefix names = %q, %q; want s3 bucket=\"b\" prefix=\"prod/\" endpoint=\"\" region=\"\"", pfxA, pfxB)
	}
	if doubleSlash := mustName("s3://b/prod//", nil); doubleSlash == pfxA {
		t.Errorf("s3://b/prod and s3://b/prod// collided with %q", doubleSlash)
	}
	if rootNoSlash, rootOneSlash, rootTwoSlash := mustName("s3://b", nil), mustName("s3://b/", nil), mustName("s3://b//", nil); rootNoSlash != rootOneSlash || rootNoSlash == rootTwoSlash {
		t.Errorf("root slash names = %q, %q, %q; want first two equal and third distinct", rootNoSlash, rootOneSlash, rootTwoSlash)
	}
	// Prefix containing delimiter words or quotes cannot collide with another URL/env.
	delimA := mustName("s3://dbbackups/prod", env(map[string]string{"AWS_REGION": "ap-northeast-1"}))
	delimB := mustName("s3://dbbackups/prod%20endpoint=%20region=ap-northeast-1", nil)
	if delimA == delimB {
		t.Errorf("delimiter prefix collided with region env: %q", delimA)
	}
	quoteA := mustName("s3://b/prod", env(map[string]string{"AWS_ENDPOINT_URL_S3": "http://x", "AWS_REGION": "y"}))
	quoteB := mustName(`s3://b/prod%22%20endpoint=%22http://x%22%20region=%22y`, nil)
	if quoteA == quoteB {
		t.Errorf("quoted prefix collided with endpoint/region env: %q", quoteA)
	}
	epDelimA := mustName("s3://b", env(map[string]string{"AWS_ENDPOINT_URL_S3": "http://h/p", "AWS_REGION": "r1 region=r2"}))
	epDelimB := mustName("s3://b", env(map[string]string{"AWS_ENDPOINT_URL_S3": "http://h/p region=r1", "AWS_REGION": "r2"}))
	if epDelimA == epDelimB {
		t.Errorf("endpoint containing region delimiter collided with region env: %q", epDelimA)
	}
	if mustName("file:///b", nil) == mustName("s3://b", nil) {
		t.Error("file:// and s3:// produced same Name")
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
