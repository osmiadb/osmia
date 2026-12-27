package objstore

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

func FuzzName(f *testing.F) {
	f.Add("s3://b", "", "", false, "s3://b//", "", "", false)
	f.Add("s3://b", "", "", false, "s3://b/", "", "", false)
	f.Add("s3://b/prod", "", "ap-northeast-1", false, "s3://b/prod/", "", "ap-northeast-1", true)
	f.Add("s3://b/prod", "", "ap-northeast-1", false, "s3://b/prod%20endpoint=%20region=ap-northeast-1", "", "", false)
	f.Add("s3://b/prod", "http://127.0.0.1:9000/", "us-east-1", false, "s3://b/prod/", "http://127.0.0.1:9000", "us-east-1", true)
	f.Add("s3://b/prod", "http://x", "y", false, "s3://b/prod%22%20endpoint=%22http://x%22%20region=%22y", "", "", false)
	f.Add("s3://b", "http://h/p", "r1 region=r2", false, "s3://b", "http://h/p region=r1", "r2", false)
	f.Add("file:///var/backups", "", "", false, "file://localhost/var/backups/", "", "", false)
	f.Add("s3://b", "", "", false, "file:///b", "", "", false)

	key := backupfmt.MarkerKey()
	f.Fuzz(func(t *testing.T, u1, ep1, reg1 string, fb1 bool, u2, ep2, reg2 string, fb2 bool) {
		lookup := func(ep, reg string, fallback bool) func(string) (string, bool) {
			epKey := "AWS_ENDPOINT_URL_S3"
			regKey := "AWS_REGION"
			if fallback {
				epKey = "AWS_ENDPOINT_URL"
				regKey = "AWS_DEFAULT_REGION"
			}
			return func(k string) (string, bool) {
				switch k {
				case epKey:
					if ep != "" {
						return ep, true
					}
				case regKey:
					if reg != "" {
						return reg, true
					}
				}
				return "", false
			}
		}
		l1, l2 := lookup(ep1, reg1, fb1), lookup(ep2, reg2, fb2)
		n1, err1 := Name(u1, l1)
		n2, err2 := Name(u2, l2)
		if err1 != nil || err2 != nil {
			return
		}
		d1, err := parseDestination(u1)
		if err != nil {
			t.Fatalf("parseDestination(%q) failed after Name succeeded: %v", u1, err)
		}
		d2, err := parseDestination(u2)
		if err != nil {
			t.Fatalf("parseDestination(%q) failed after Name succeeded: %v", u2, err)
		}
		sameDest := false
		switch a := d1.(type) {
		case fileDest:
			b, ok := d2.(fileDest)
			sameDest = ok && a.dir == b.dir
		case s3Dest:
			b, ok := d2.(s3Dest)
			if ok {
				e1, err := resolveS3Endpoint(l1)
				if err != nil {
					t.Fatalf("resolveS3Endpoint(%q): %v", ep1, err)
				}
				e2, err := resolveS3Endpoint(l2)
				if err != nil {
					t.Fatalf("resolveS3Endpoint(%q): %v", ep2, err)
				}
				e1 = strings.TrimRight(e1, "/")
				e2 = strings.TrimRight(e2, "/")
				s1 := s3Store{prefix: a.prefix}
				s2 := s3Store{prefix: b.prefix}
				sameDest = a.bucket == b.bucket && s1.fullKey(key) == s2.fullKey(key) && e1 == e2 && reg1 == reg2
			}
		}
		if (n1 == n2) != sameDest {
			t.Fatalf("Name(%q, %q, %q)=%q vs Name(%q, %q, %q)=%q: sameName=%t, sameDest=%t",
				u1, ep1, reg1, n1, u2, ep2, reg2, n2, n1 == n2, sameDest)
		}
	})
}
