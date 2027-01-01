package objstore

import (
	"context"
	"fmt"
	"net/netip"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
)

//sumtype:decl
type destSpec interface {
	isDestSpec()
}

type fileDest struct {
	dir string
}

type s3Dest struct {
	bucket string
	prefix string
}

func (fileDest) isDestSpec() {}
func (s3Dest) isDestSpec()   {}

// parseDestination parses rawURL into a fileDest or s3Dest without echoing the
// raw URL or query parameters in any returned error.
func parseDestination(rawURL string) (destSpec, error) {
	if rawURL == "" {
		return nil, &ConfigError{msg: "backup url: must not be empty"}
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, &ConfigError{msg: "backup url: invalid URL syntax"}
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, &ConfigError{msg: "backup url: query parameters and fragments are not allowed"}
	}
	if u.User != nil {
		return nil, &ConfigError{msg: "backup url: embedded credentials are not allowed"}
	}
	switch u.Scheme {
	case "file":
		if u.Host != "" && u.Host != "localhost" {
			return nil, &ConfigError{msg: "backup url: file URL host must be empty or localhost"}
		}
		if u.Path == "" || !strings.HasPrefix(u.Path, "/") {
			return nil, &ConfigError{msg: "backup url: file URL path must be absolute"}
		}
		if hasControlOrBackslash(u.Path) || hasDotDotSegment(u.Path) {
			return nil, &ConfigError{msg: "backup url: file URL path contains forbidden segment or character"}
		}
		return fileDest{dir: filepath.Clean(u.Path)}, nil
	case "s3":
		if u.Host == "" {
			return nil, &ConfigError{msg: "backup url: s3 URL must specify a bucket"}
		}
		prefix := strings.TrimPrefix(u.Path, "/")
		if prefix != "" {
			if hasControlOrBackslash(prefix) || hasDotDotSegment(prefix) {
				return nil, &ConfigError{msg: "backup url: s3 URL prefix contains forbidden segment or character"}
			}
			if !strings.HasSuffix(prefix, "/") {
				prefix += "/"
			}
		}
		return s3Dest{bucket: u.Host, prefix: prefix}, nil
	default:
		return nil, &ConfigError{msg: "backup url: scheme must be file or s3"}
	}
}

// Name returns a canonical string identifying the destination of rawURL
// without credentials. Two valid destinations produce the same Name if and
// only if they resolve to the same store root: the cleaned absolute path for
// file://, or the bucket, prefix as prepended to object keys, endpoint (less
// one trailing slash, which is all that the request path drops), and region for
// s3://. The region is the one the store uses, from lookup or the shared AWS
// config files it names, and Name fails when those files cannot be loaded.
// Every part is quoted with strconv.Quote so delimiters inside a value cannot
// collide with another destination.
func Name(rawURL string, lookup func(string) (string, bool)) (string, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	dest, err := parseDestination(rawURL)
	if err != nil {
		return "", err
	}
	switch d := dest.(type) {
	case s3Dest:
		endpoint, err := resolveS3Endpoint(lookup)
		if err != nil {
			return "", err
		}
		endpoint = strings.TrimSuffix(endpoint, "/")
		region, _, err := resolveS3Region(context.Background(), false, lookup)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("s3 bucket=%s prefix=%s endpoint=%s region=%s",
			strconv.Quote(d.bucket),
			strconv.Quote(d.prefix),
			strconv.Quote(endpoint),
			strconv.Quote(region),
		), nil
	case fileDest:
		return "file dir=" + strconv.Quote(d.dir), nil
	default:
		return "", &ConfigError{msg: "backup url: unsupported destination scheme"}
	}
}

// URLOfName extracts the canonical URL (without endpoint, region, or
// credentials) from a string produced by Name.
func URLOfName(name string) (string, bool) {
	if rest, ok := strings.CutPrefix(name, "file dir="); ok {
		dir, tail, ok := unquotePrefix(rest)
		if !ok || tail != "" || !strings.HasPrefix(dir, "/") {
			return "", false
		}
		return (&url.URL{Scheme: "file", Path: dir}).String(), true
	}
	rest, ok := strings.CutPrefix(name, "s3 bucket=")
	if !ok {
		return "", false
	}
	bucket, rest, ok := unquotePrefix(rest)
	if !ok || bucket == "" {
		return "", false
	}
	rest, ok = strings.CutPrefix(rest, " prefix=")
	if !ok {
		return "", false
	}
	prefix, rest, ok := unquotePrefix(rest)
	if !ok {
		return "", false
	}
	rest, ok = strings.CutPrefix(rest, " endpoint=")
	if !ok {
		return "", false
	}
	if _, rest, ok = unquotePrefix(rest); !ok {
		return "", false
	}
	rest, ok = strings.CutPrefix(rest, " region=")
	if !ok {
		return "", false
	}
	if _, rest, ok = unquotePrefix(rest); !ok || rest != "" {
		return "", false
	}
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return (&url.URL{Scheme: "s3", Host: bucket}).String(), true
	}
	return (&url.URL{Scheme: "s3", Host: bucket, Path: "/" + prefix}).String(), true
}

func unquotePrefix(s string) (string, string, bool) {
	val, err := strconv.QuotedPrefix(s)
	if err != nil {
		return "", "", false
	}
	unquoted, err := strconv.Unquote(val)
	if err != nil {
		return "", "", false
	}
	return unquoted, s[len(val):], true
}

func resolveS3Endpoint(lookup func(string) (string, bool)) (string, error) {
	raw := lookupString(lookup, "AWS_ENDPOINT_URL_S3")
	if raw == "" {
		raw = lookupString(lookup, "AWS_ENDPOINT_URL")
	}
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", &ConfigError{msg: "backup s3 endpoint: invalid URL syntax"}
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", &ConfigError{msg: "backup s3 endpoint: scheme must be http or https"}
	}
	if u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", &ConfigError{msg: "backup s3 endpoint: must contain only scheme, host, and optional path"}
	}
	return u.String(), nil
}

func resolveS3PathStyle(lookup func(string) (string, bool), endpoint string) (bool, error) {
	if raw, ok := lookup("AWS_S3_USE_PATH_STYLE"); ok {
		switch raw {
		case "true":
			return true, nil
		case "false":
			return false, nil
		default:
			return false, &ConfigError{msg: "AWS_S3_USE_PATH_STYLE must be \"true\" or \"false\""}
		}
	}
	if endpoint == "" {
		return false, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return false, &ConfigError{msg: "backup s3 endpoint: invalid URL syntax"}
	}
	host := u.Hostname()
	if host == "localhost" {
		return true, nil
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return true, nil
	}
	return false, nil
}

func resolveRequestChecksum(lookup func(string) (string, bool)) (aws.RequestChecksumCalculation, error) {
	raw, ok := lookup("AWS_REQUEST_CHECKSUM_CALCULATION")
	if !ok {
		return aws.RequestChecksumCalculationWhenRequired, nil
	}
	switch strings.ToLower(raw) {
	case "when_required":
		return aws.RequestChecksumCalculationWhenRequired, nil
	case "when_supported":
		return aws.RequestChecksumCalculationWhenSupported, nil
	default:
		return aws.RequestChecksumCalculationUnset, &ConfigError{msg: "AWS_REQUEST_CHECKSUM_CALCULATION must be \"when_required\" or \"when_supported\""}
	}
}

func resolveResponseChecksum(lookup func(string) (string, bool)) (aws.ResponseChecksumValidation, error) {
	raw, ok := lookup("AWS_RESPONSE_CHECKSUM_VALIDATION")
	if !ok {
		return aws.ResponseChecksumValidationWhenRequired, nil
	}
	switch strings.ToLower(raw) {
	case "when_required":
		return aws.ResponseChecksumValidationWhenRequired, nil
	case "when_supported":
		return aws.ResponseChecksumValidationWhenSupported, nil
	default:
		return aws.ResponseChecksumValidationUnset, &ConfigError{msg: "AWS_RESPONSE_CHECKSUM_VALIDATION must be \"when_required\" or \"when_supported\""}
	}
}

func lookupString(lookup func(string) (string, bool), key string) string {
	v, ok := lookup(key)
	if !ok {
		return ""
	}
	return v
}

func hasControlOrBackslash(s string) bool {
	for i := range len(s) {
		c := s[i]
		if c == '\\' || c < 0x20 || c == 0x7f {
			return true
		}
	}
	return false
}

func hasDotDotSegment(s string) bool {
	for seg := range strings.SplitSeq(s, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}
