package objstore

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
)

// envOf looks up the non-empty values of vars.
func envOf(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v := vars[k]
		return v, v != ""
	}
}

func TestNameUsesTheRegionOfTheStore(t *testing.T) {
	dir := t.TempDir()
	config := func(file, region string) string {
		path := filepath.Join(dir, file)
		if err := os.WriteFile(path, []byte("[default]\nregion = "+region+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	us, cn := config("us", "us-east-1"), config("cn", "cn-north-1")

	names := map[string]string{}
	for _, tc := range []struct {
		desc string
		vars map[string]string
		want string
	}{
		{"profile of us", map[string]string{"AWS_CONFIG_FILE": us}, "us-east-1"},
		{"profile of cn", map[string]string{"AWS_CONFIG_FILE": cn}, "cn-north-1"},
		{"variable over profile", map[string]string{"AWS_CONFIG_FILE": cn, "AWS_DEFAULT_REGION": "eu-west-1"}, "eu-west-1"},
		{"AWS_REGION over AWS_DEFAULT_REGION", map[string]string{"AWS_REGION": "ap-south-1", "AWS_DEFAULT_REGION": "sa-east-1"}, "ap-south-1"},
	} {
		tc.vars["AWS_ACCESS_KEY_ID"], tc.vars["AWS_SECRET_ACCESS_KEY"] = "id", "secret"
		lookup := envOf(tc.vars)
		st, err := openS3(t.Context(), s3Dest{bucket: "b"}, Options{LookupEnv: lookup})
		if err != nil {
			t.Fatalf("%s: openS3: %v", tc.desc, err)
		}
		region := st.client.Options().Region
		if err := st.Close(); err != nil {
			t.Fatalf("%s: Close: %v", tc.desc, err)
		}
		name, err := Name("s3://b", lookup)
		if err != nil {
			t.Fatalf("%s: Name: %v", tc.desc, err)
		}
		if region != tc.want || !strings.HasSuffix(name, " region="+strconv.Quote(tc.want)) {
			t.Errorf("%s: store region %q, Name %q; want region %q", tc.desc, region, name, tc.want)
		}
		names[name] = tc.desc
	}
	if len(names) != 4 {
		t.Errorf("names = %v; want one for each region", names)
	}

	_, err := Name("s3://b", envOf(map[string]string{"AWS_CONFIG_FILE": us, "AWS_PROFILE": "absent"}))
	if _, ok := errors.AsType[*ConfigError](err); !ok {
		t.Errorf("Name with an absent profile: error = %v; want *ConfigError", err)
	}
}

func TestNameDropsAtMostOneTrailingSlashOfTheEndpoint(t *testing.T) {
	name := func(endpoint string) string {
		n, err := Name("s3://b", envOf(map[string]string{"AWS_ENDPOINT_URL_S3": endpoint}))
		if err != nil {
			t.Fatalf("Name with endpoint %q: %v", endpoint, err)
		}
		return n
	}
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{"http://h", "http://h/", true},
		{"http://h/p", "http://h/p/", true},
		{"http://h", "http://h//", false},
		{"http://h/p", "http://h/p//", false},
	} {
		if a, b := name(tc.a), name(tc.b); (a == b) != tc.same {
			t.Errorf("Name of %q = %q, of %q = %q; want same = %t", tc.a, a, tc.b, b, tc.same)
		}
	}
}

func FuzzName(f *testing.F) {
	f.Add("s3://b", "", "", "", false, "s3://b//", "", "", "", false)
	f.Add("s3://b", "", "", "", false, "s3://b/", "", "", "", false)
	f.Add("s3://b/prod", "", "ap-northeast-1", "", false, "s3://b/prod/", "", "", "ap-northeast-1", true)
	f.Add("s3://b/prod", "", "ap-northeast-1", "", false, "s3://b/prod%20endpoint=%20region=ap-northeast-1", "", "", "", false)
	f.Add("s3://b/prod", "http://127.0.0.1:9000/", "us-east-1", "", false, "s3://b/prod/", "http://127.0.0.1:9000", "", "us-east-1", true)
	f.Add("s3://b/prod", "http://x", "y", "", false, "s3://b/prod%22%20endpoint=%22http://x%22%20region=%22y", "", "", "", false)
	f.Add("s3://b", "http://h/p", "r1 region=r2", "", false, "s3://b", "http://h/p region=r1", "r2", "", false)
	f.Add("s3://b", "http://h", "", "", false, "s3://b", "http://h//", "", "", false)
	f.Add("s3://b", "http://h/p", "", "", false, "s3://b", "http://h/p//", "", "", false)
	f.Add("s3://b", "", "r1", "r2", false, "s3://b", "", "r2", "r1", false)
	f.Add("s3://b", "", "r1", "r2", false, "s3://b", "", "r1", "", false)
	f.Add("file:///var/backups", "", "", "", false, "file://localhost/var/backups/", "", "", "", false)
	f.Add("s3://b", "", "", "", false, "file:///b", "", "", "", false)

	key := backupfmt.MarkerKey()
	f.Fuzz(func(t *testing.T, u1, ep1, reg1, def1 string, fb1 bool, u2, ep2, reg2, def2 string, fb2 bool) {
		lookup := func(ep, reg, def string, fallback bool) func(string) (string, bool) {
			epKey := "AWS_ENDPOINT_URL_S3"
			if fallback {
				epKey = "AWS_ENDPOINT_URL"
			}
			return envOf(map[string]string{epKey: ep, "AWS_REGION": reg, "AWS_DEFAULT_REGION": def})
		}
		l1, l2 := lookup(ep1, reg1, def1, fb1), lookup(ep2, reg2, def2, fb2)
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
		// target is where the S3 client sends a request: the endpoint path
		// joined as the SDK joins it, and the region the store resolves.
		target := func(lookup func(string) (string, bool)) string {
			endpoint, err := resolveS3Endpoint(lookup)
			if err != nil {
				t.Fatalf("resolveS3Endpoint: %v", err)
			}
			if endpoint != "" {
				u, err := url.Parse(endpoint)
				if err != nil {
					t.Fatalf("url.Parse(%q): %v", endpoint, err)
				}
				endpoint = u.Scheme + "://" + strconv.Quote(u.Host) + smithyhttp.JoinPath(u.EscapedPath(), "/object")
			}
			region, _, err := resolveS3Region(t.Context(), false, lookup)
			if err != nil {
				t.Fatalf("resolveS3Region: %v", err)
			}
			return strconv.Quote(endpoint) + strconv.Quote(region)
		}
		sameDest := false
		switch a := d1.(type) {
		case fileDest:
			b, ok := d2.(fileDest)
			sameDest = ok && a.dir == b.dir
		case s3Dest:
			b, ok := d2.(s3Dest)
			if ok {
				s1 := s3Store{prefix: a.prefix}
				s2 := s3Store{prefix: b.prefix}
				sameDest = a.bucket == b.bucket && s1.fullKey(key) == s2.fullKey(key) && target(l1) == target(l2)
			}
		}
		if (n1 == n2) != sameDest {
			t.Fatalf("Name(%q, %q, %q, %q)=%q vs Name(%q, %q, %q, %q)=%q: sameName=%t, sameDest=%t",
				u1, ep1, reg1, def1, n1, u2, ep2, reg2, def2, n2, n1 == n2, sameDest)
		}
	})
}

func TestURLOfNameRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		desc   string
		rawURL string
		vars   map[string]string
		want   string
	}{
		{"file simple", "file:///var/backups/osmia", nil, "file:///var/backups/osmia"},
		{"file trailing slash", "file:///var/backups/osmia/", nil, "file:///var/backups/osmia"},
		{"file spaces", "file:///var/backups/my%20dir", nil, "file:///var/backups/my%20dir"},
		{"s3 bucket only", "s3://my-bucket", map[string]string{"AWS_REGION": "us-east-1"}, "s3://my-bucket"},
		{"s3 prefix and endpoint", "s3://my-bucket/prod/", map[string]string{"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:9000", "AWS_REGION": "ap-northeast-1"}, "s3://my-bucket/prod"},
		{"s3 special chars in prefix", "s3://my-bucket/a%22%20endpoint=%22x%22%20region=%22y", map[string]string{"AWS_REGION": "eu-west-1"}, "s3://my-bucket/a%22%20endpoint=%22x%22%20region=%22y"},
	} {
		name, err := Name(tc.rawURL, envOf(tc.vars))
		if err != nil {
			t.Fatalf("%s: Name(%q): %v", tc.desc, tc.rawURL, err)
		}
		got, ok := URLOfName(name)
		if !ok || got != tc.want {
			t.Errorf("%s: URLOfName(%q) = (%q, %t), want (%q, true)", tc.desc, name, got, ok, tc.want)
		}
	}
	for _, bad := range []string{
		"",
		`file dir="relative/path"`,
		`file dir="/abs" extra`,
		`s3 bucket="" prefix="" endpoint="" region=""`,
		`s3 bucket="b" prefix="p" endpoint=""`,
		`s3 bucket="b" prefix="p" endpoint="" region="r" extra`,
		`unknown`,
	} {
		if got, ok := URLOfName(bad); ok {
			t.Errorf("URLOfName(%q) = (%q, true), want (_, false)", bad, got)
		}
	}
}
