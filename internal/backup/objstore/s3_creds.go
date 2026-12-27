package objstore

import (
	"cmp"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/ec2rolecreds"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
	"github.com/aws/aws-sdk-go-v2/credentials/ssocreds"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/feature/ec2/imds"
	"github.com/aws/aws-sdk-go-v2/service/sso"
	"github.com/aws/aws-sdk-go-v2/service/ssooidc"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	maxS3Redirects = 10

	defaultIMDSIPv4Endpoint = "http://169.254.169.254"
	defaultIMDSIPv6Endpoint = "http://[fd00:ec2::254]"
	imdsDialTimeout         = 250 * time.Millisecond
	imdsResponseTimeout     = 500 * time.Millisecond

	ecsContainerEndpoint = "http://169.254.170.2"
)

var (
	ecsContainerIPv4 = netip.AddrFrom4([4]byte{169, 254, 170, 2})
	eksContainerIPv4 = netip.AddrFrom4([4]byte{169, 254, 170, 23})
	eksContainerIPv6 = netip.MustParseAddr("fd00:ec2::23")

	sensitiveRedirectHeaders = []string{
		"X-Amz-Security-Token",
		"X-Amz-S3session-Token",
		"X-Amz-Server-Side-Encryption-Customer-Algorithm",
		"X-Amz-Server-Side-Encryption-Customer-Key",
		"X-Amz-Server-Side-Encryption-Customer-Key-Md5",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key-Md5",
		"X-Amz-Sso_bearer_token",
	}
)

type s3Clients struct {
	s3Client        *http.Client
	baseTransport   http.RoundTripper
	ownedTransports []*http.Transport
	customTransport bool
}

func newS3Clients(opts Options, lookup func(string) (string, bool)) (*s3Clients, error) {
	if opts.Transport != nil {
		return &s3Clients{
			s3Client: &http.Client{
				Transport:     opts.Transport,
				CheckRedirect: s3CheckRedirect,
			},
			baseTransport:   opts.Transport,
			customTransport: true,
		}, nil
	}
	var proxyFn func(*http.Request) (*url.URL, error)
	if !opts.IsolateEnv {
		var err error
		proxyFn, err = proxyFuncFromLookup(lookup)
		if err != nil {
			return nil, err
		}
	}
	tr := cloneDefaultTransport()
	tr.Proxy = proxyFn
	return &s3Clients{
		s3Client: &http.Client{
			Transport:     tr,
			CheckRedirect: s3CheckRedirect,
		},
		baseTransport:   tr,
		ownedTransports: []*http.Transport{tr},
	}, nil
}

func (c *s3Clients) newIMDSClient() *http.Client {
	if c.customTransport {
		return &http.Client{
			Transport:     c.baseTransport,
			CheckRedirect: rejectAllRedirects,
		}
	}
	tr := cloneDefaultTransport()
	// IMDS must never go through a proxy.
	tr.Proxy = nil
	dialer := &net.Dialer{Timeout: imdsDialTimeout}
	tr.DialContext = dialer.DialContext
	tr.ResponseHeaderTimeout = imdsResponseTimeout
	c.ownedTransports = append(c.ownedTransports, tr)
	return &http.Client{
		Transport:     tr,
		CheckRedirect: rejectAllRedirects,
	}
}

func (c *s3Clients) newContainerCredsClient(scheme string) *http.Client {
	if c.customTransport || scheme != "http" {
		return &http.Client{
			Transport:     c.baseTransport,
			CheckRedirect: rejectAllRedirects,
		}
	}
	// Link-local and loopback HTTP container endpoints must never go through a proxy.
	tr := cloneDefaultTransport()
	tr.Proxy = nil
	c.ownedTransports = append(c.ownedTransports, tr)
	return &http.Client{
		Transport:     tr,
		CheckRedirect: rejectAllRedirects,
	}
}

func cloneDefaultTransport() *http.Transport {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		return dt.Clone()
	}
	return &http.Transport{}
}

// s3CheckRedirect follows only 307 and 308 redirects, which preserve the HTTP
// method and body. All other redirects (including 301, 302, and 303, which can
// downgrade PUT to GET) stop and surface the redirect response as a failure.
func s3CheckRedirect(req *http.Request, via []*http.Request) error {
	if req.Response == nil {
		return http.ErrUseLastResponse
	}
	switch req.Response.StatusCode {
	case http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		if len(via) >= maxS3Redirects {
			return errors.New("stopped after 10 redirects")
		}
		if redirectLeftOriginalHost(req, via) {
			for _, h := range sensitiveRedirectHeaders {
				req.Header.Del(h)
			}
		}
		return nil
	default:
		return http.ErrUseLastResponse
	}
}

func rejectAllRedirects(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func redirectLeftOriginalHost(req *http.Request, via []*http.Request) bool {
	if len(via) == 0 {
		return false
	}
	host := via[0].URL.Host
	if req.URL.Host != host {
		return true
	}
	for _, prev := range via[1:] {
		if prev.URL.Host != host {
			return true
		}
	}
	return false
}

type noProxyEntry struct {
	wildcard      bool
	prefix        netip.Prefix
	addr          netip.Addr
	domain        string
	subdomainOnly bool
	port          string
}

func (e noProxyEntry) matches(host, port string) bool {
	if e.wildcard {
		return true
	}
	if e.port != "" && e.port != port {
		return false
	}
	if e.prefix.IsValid() {
		addr, err := netip.ParseAddr(host)
		return err == nil && (e.prefix.Contains(addr) || e.prefix.Contains(addr.Unmap()))
	}
	if e.addr.IsValid() {
		addr, err := netip.ParseAddr(host)
		return err == nil && addr.Unmap() == e.addr
	}
	if e.domain == "" {
		return false
	}
	lower := strings.ToLower(host)
	if e.subdomainOnly {
		return strings.HasSuffix(lower, "."+e.domain)
	}
	return lower == e.domain || strings.HasSuffix(lower, "."+e.domain)
}

func parseNoProxy(raw string) []noProxyEntry {
	var entries []noProxyEntry
	for part := range strings.SplitSeq(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if part == "*" {
			entries = append(entries, noProxyEntry{wildcard: true})
			continue
		}
		if prefix, err := netip.ParsePrefix(part); err == nil {
			entries = append(entries, noProxyEntry{prefix: prefix})
			continue
		}
		host := part
		port := ""
		if h, p, err := net.SplitHostPort(part); err == nil {
			if h == "" {
				continue
			}
			host, port = h, p
		}
		if addr, err := netip.ParseAddr(strings.Trim(host, "[]")); err == nil {
			entries = append(entries, noProxyEntry{addr: addr.Unmap(), port: port})
			continue
		}
		dom := strings.ToLower(host)
		subdomainOnly := false
		if trimmed, ok := strings.CutPrefix(dom, "*."); ok {
			dom = trimmed
			subdomainOnly = true
		} else if trimmed, ok := strings.CutPrefix(dom, "."); ok {
			dom = trimmed
			subdomainOnly = true
		}
		if dom != "" {
			entries = append(entries, noProxyEntry{domain: dom, subdomainOnly: subdomainOnly, port: port})
		}
	}
	return entries
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Unmap().IsLoopback()
}

func parseProxyURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, &ConfigError{msg: "backup s3 proxy: invalid proxy URL"}
	}
	switch u.Scheme {
	case "http", "https", "socks5", "socks5h":
		return u, nil
	default:
		return nil, &ConfigError{msg: "backup s3 proxy: unsupported proxy URL scheme"}
	}
}

func proxyFuncFromLookup(lookup func(string) (string, bool)) (func(*http.Request) (*url.URL, error), error) {
	httpRaw := cmp.Or(lookupString(lookup, "HTTP_PROXY"), lookupString(lookup, "http_proxy"))
	httpsRaw := cmp.Or(lookupString(lookup, "HTTPS_PROXY"), lookupString(lookup, "https_proxy"))
	if httpRaw == "" && httpsRaw == "" {
		return nil, nil
	}
	httpURL, err := parseProxyURL(httpRaw)
	if err != nil {
		return nil, err
	}
	httpsURL, err := parseProxyURL(httpsRaw)
	if err != nil {
		return nil, err
	}
	noProxy := parseNoProxy(cmp.Or(lookupString(lookup, "NO_PROXY"), lookupString(lookup, "no_proxy")))
	return func(req *http.Request) (*url.URL, error) {
		if req.URL == nil {
			return nil, nil
		}
		host := req.URL.Hostname()
		if isLoopbackHost(host) {
			return nil, nil
		}
		port := req.URL.Port()
		if port == "" {
			switch req.URL.Scheme {
			case "http":
				port = "80"
			case "https":
				port = "443"
			}
		}
		for _, entry := range noProxy {
			if entry.matches(host, port) {
				return nil, nil
			}
		}
		switch req.URL.Scheme {
		case "http":
			return httpURL, nil
		case "https":
			return httpsURL, nil
		default:
			return nil, nil
		}
	}, nil
}

type credEnv struct {
	ctx        context.Context
	fsys       vfs.FS
	clients    *s3Clients
	lookup     func(string) (string, bool)
	region     string
	accessKey  string
	secretKey  string
	sessionTok string
	sharedCfg  *config.SharedConfig
}

// resolveS3Region returns the region and the shared config profile that lookup
// names. AWS_REGION wins over AWS_DEFAULT_REGION, and both win over the region
// of the profile. The region is "" when none of them names one. With isolateEnv
// no shared config file is read. It never falls back to $HOME/.aws.
func resolveS3Region(ctx context.Context, isolateEnv bool, lookup func(string) (string, bool)) (string, opt.Val[config.SharedConfig], error) {
	region := cmp.Or(lookupString(lookup, "AWS_REGION"), lookupString(lookup, "AWS_DEFAULT_REGION"))
	configFile := lookupString(lookup, "AWS_CONFIG_FILE")
	credsFile := lookupString(lookup, "AWS_SHARED_CREDENTIALS_FILE")
	profile := cmp.Or(lookupString(lookup, "AWS_PROFILE"), lookupString(lookup, "AWS_DEFAULT_PROFILE"))
	if isolateEnv || (configFile == "" && credsFile == "" && profile == "") {
		return region, opt.None[config.SharedConfig](), nil
	}
	// Always pass explicit non-nil slices so LoadSharedConfigProfile never
	// falls back to os.UserHomeDir() / $HOME/.aws.
	cfgFiles := []string{}
	if configFile != "" {
		cfgFiles = []string{configFile}
	}
	credFiles := []string{}
	if credsFile != "" {
		credFiles = []string{credsFile}
	}
	loaded, err := config.LoadSharedConfigProfile(ctx, cmp.Or(profile, config.DefaultSharedConfigProfile), func(o *config.LoadSharedConfigOptions) {
		o.ConfigFiles = cfgFiles
		o.CredentialsFiles = credFiles
	})
	if err != nil {
		return "", opt.None[config.SharedConfig](), &ConfigError{msg: "backup s3 configuration: failed to load shared AWS config"}
	}
	return cmp.Or(region, loaded.Region), opt.Some(loaded), nil
}

// resolveS3Credentials resolves region and credentials solely from lookup and
// fsys without calling config.LoadDefaultConfig or reading ambient os.Getenv or
// $HOME/.aws. Configured sources that are invalid or unusable return
// *ConfigError and never fall through to IMDS.
func resolveS3Credentials(
	ctx context.Context,
	fsys vfs.FS,
	clients *s3Clients,
	isolateEnv bool,
	lookup func(string) (string, bool),
) (string, aws.CredentialsProvider, error) {
	accessKey := cmp.Or(lookupString(lookup, "AWS_ACCESS_KEY_ID"), lookupString(lookup, "AWS_ACCESS_KEY"))
	secretKey := cmp.Or(lookupString(lookup, "AWS_SECRET_ACCESS_KEY"), lookupString(lookup, "AWS_SECRET_KEY"))
	sessionToken := lookupString(lookup, "AWS_SESSION_TOKEN")
	if (accessKey == "") != (secretKey == "") {
		return "", nil, &ConfigError{msg: "backup s3 credentials: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together"}
	}
	var staticCreds aws.CredentialsProvider
	if accessKey != "" {
		staticCreds = credentials.NewStaticCredentialsProvider(accessKey, secretKey, sessionToken)
	}
	region, profileCfg, err := resolveS3Region(ctx, isolateEnv, lookup)
	if err != nil {
		return "", nil, err
	}
	if region == "" {
		return "", nil, &ConfigError{msg: "backup s3 configuration: AWS_REGION or AWS_DEFAULT_REGION must be set"}
	}
	if isolateEnv {
		return region, staticCreds, nil
	}
	var sharedCfg *config.SharedConfig
	if loaded, ok := profileCfg.Get(); ok {
		sharedCfg = &loaded
	}

	env := credEnv{
		ctx:        ctx,
		fsys:       fsys,
		clients:    clients,
		lookup:     lookup,
		region:     region,
		accessKey:  accessKey,
		secretKey:  secretKey,
		sessionTok: sessionToken,
		sharedCfg:  sharedCfg,
	}

	webTokenFile := lookupString(lookup, "AWS_WEB_IDENTITY_TOKEN_FILE")
	envRoleARN := lookupString(lookup, "AWS_ROLE_ARN")
	containerRelURI := lookupString(lookup, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
	containerFullURI := lookupString(lookup, "AWS_CONTAINER_CREDENTIALS_FULL_URI")

	var creds aws.CredentialsProvider
	switch {
	case staticCreds != nil:
		creds = staticCreds
	case webTokenFile != "":
		creds, err = env.resolveWebIdentity(webTokenFile, envRoleARN, lookupString(lookup, "AWS_ROLE_SESSION_NAME"))
	case sharedCfg != nil && hasProfileCreds(sharedCfg):
		creds, err = env.resolveFromProfile(sharedCfg)
	case sharedCfg != nil && sharedCfg.RoleARN != "":
		return "", nil, &ConfigError{msg: "backup s3 credentials: profile role_arn requires source_profile or credential_source"}
	case containerRelURI != "" || containerFullURI != "":
		creds, err = env.resolveContainerCreds()
	default:
		creds, err = env.resolveIMDSCreds()
	}
	if err != nil {
		return "", nil, err
	}
	return region, creds, nil
}

func hasProfileCreds(cfg *config.SharedConfig) bool {
	return cfg.Source != nil ||
		cfg.Credentials.HasKeys() ||
		cfg.CredentialSource != "" ||
		cfg.WebIdentityTokenFile != "" ||
		hasSSOConfig(cfg) ||
		cfg.CredentialProcess != "" ||
		cfg.LoginSession != ""
}

func hasSSOConfig(cfg *config.SharedConfig) bool {
	return cfg.SSOSessionName != "" ||
		cfg.SSORegion != "" ||
		cfg.SSOAccountID != "" ||
		cfg.SSOStartURL != "" ||
		cfg.SSORoleName != ""
}

func (e credEnv) resolveFromProfile(cfg *config.SharedConfig) (aws.CredentialsProvider, error) {
	var base aws.CredentialsProvider
	var err error
	containerRelURI := lookupString(e.lookup, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
	containerFullURI := lookupString(e.lookup, "AWS_CONTAINER_CREDENTIALS_FULL_URI")

	switch {
	case cfg.Source != nil:
		base, err = e.resolveFromProfile(cfg.Source)
	case cfg.Credentials.HasKeys():
		base = credentials.StaticCredentialsProvider{Value: cfg.Credentials}
	case cfg.CredentialSource != "":
		base, err = e.resolveCredentialSource(cfg.CredentialSource)
	case cfg.WebIdentityTokenFile != "":
		return e.resolveWebIdentity(cfg.WebIdentityTokenFile, cfg.RoleARN, cfg.RoleSessionName)
	case hasSSOConfig(cfg):
		base, err = e.resolveSSO(cfg)
	case cfg.CredentialProcess != "":
		return nil, &ConfigError{msg: "backup s3 credentials: credential_process is not supported"}
	case cfg.LoginSession != "":
		return nil, &ConfigError{msg: "backup s3 credentials: login_session is not supported"}
	case containerRelURI != "" || containerFullURI != "":
		base, err = e.resolveContainerCreds()
	case cfg.RoleARN != "":
		return nil, &ConfigError{msg: "backup s3 credentials: profile role_arn requires source_profile or credential_source"}
	default:
		base, err = e.resolveIMDSCreds()
	}
	if err != nil {
		return nil, err
	}
	if cfg.RoleARN == "" {
		return base, nil
	}
	if cfg.MFASerial != "" {
		return nil, &ConfigError{msg: "backup s3 credentials: MFA-protected role_arn is not supported"}
	}
	stsClient := sts.NewFromConfig(aws.Config{
		Region:      e.region,
		Credentials: base,
		HTTPClient:  e.clients.s3Client,
	})
	provider := stscreds.NewAssumeRoleProvider(stsClient, cfg.RoleARN, func(o *stscreds.AssumeRoleOptions) {
		o.RoleSessionName = cfg.RoleSessionName
		if cfg.RoleDurationSeconds != nil && *cfg.RoleDurationSeconds/time.Minute > 15 {
			o.Duration = *cfg.RoleDurationSeconds
		}
		if cfg.ExternalID != "" {
			o.ExternalID = new(cfg.ExternalID)
		}
	})
	return aws.NewCredentialsCache(provider), nil
}

func (e credEnv) resolveCredentialSource(source string) (aws.CredentialsProvider, error) {
	switch source {
	case "Ec2InstanceMetadata":
		return e.resolveIMDSCreds()
	case "Environment":
		if e.accessKey == "" {
			return nil, &ConfigError{msg: "backup s3 credentials: credential_source Environment requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"}
		}
		return credentials.NewStaticCredentialsProvider(e.accessKey, e.secretKey, e.sessionTok), nil
	case "EcsContainer":
		if lookupString(e.lookup, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") == "" &&
			lookupString(e.lookup, "AWS_CONTAINER_CREDENTIALS_FULL_URI") == "" {
			return nil, &ConfigError{msg: "backup s3 credentials: credential_source EcsContainer requires a container credentials URI"}
		}
		return e.resolveContainerCreds()
	default:
		return nil, &ConfigError{msg: "backup s3 credentials: unsupported credential_source value"}
	}
}

type vfsTokenRetriever struct {
	fsys vfs.FS
	path string
}

func (r vfsTokenRetriever) GetIdentityToken() ([]byte, error) {
	return vfs.ReadFile(r.fsys, r.path)
}

func (e credEnv) resolveWebIdentity(tokenFile, roleARN, sessionName string) (aws.CredentialsProvider, error) {
	if tokenFile == "" || roleARN == "" {
		return nil, &ConfigError{msg: "backup s3 credentials: web identity requires both token file and role ARN"}
	}
	if _, err := e.fsys.Stat(tokenFile); err != nil {
		return nil, &ConfigError{msg: "backup s3 credentials: web identity token file is not readable"}
	}
	stsClient := sts.NewFromConfig(aws.Config{
		Region:     e.region,
		HTTPClient: e.clients.s3Client,
	})
	provider := stscreds.NewWebIdentityRoleProvider(stsClient, roleARN, vfsTokenRetriever{
		fsys: e.fsys,
		path: tokenFile,
	}, func(o *stscreds.WebIdentityRoleOptions) {
		o.RoleSessionName = sessionName
	})
	return aws.NewCredentialsCache(provider), nil
}

func (e credEnv) resolveContainerCreds() (aws.CredentialsProvider, error) {
	relURI := lookupString(e.lookup, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
	fullURI := lookupString(e.lookup, "AWS_CONTAINER_CREDENTIALS_FULL_URI")
	var endpointURL string
	var scheme string
	if relURI != "" {
		if !strings.HasPrefix(relURI, "/") {
			return nil, &ConfigError{msg: "backup s3 credentials: AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must start with /"}
		}
		endpointURL = ecsContainerEndpoint + relURI
		scheme = "http"
	} else {
		parsed, err := validateContainerFullURI(e.ctx, fullURI)
		if err != nil {
			return nil, err
		}
		endpointURL = parsed.String()
		scheme = parsed.Scheme
	}

	authToken := lookupString(e.lookup, "AWS_CONTAINER_AUTHORIZATION_TOKEN")
	if strings.ContainsAny(authToken, "\r\n") {
		return nil, &ConfigError{msg: "backup s3 credentials: AWS_CONTAINER_AUTHORIZATION_TOKEN contains invalid newline"}
	}
	authFilePath := lookupString(e.lookup, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")
	if authFilePath != "" {
		data, err := vfs.ReadFile(e.fsys, authFilePath)
		if err != nil {
			return nil, &ConfigError{msg: "backup s3 credentials: AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE is not readable"}
		}
		if strings.ContainsAny(string(data), "\r\n") {
			return nil, &ConfigError{msg: "backup s3 credentials: AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE contains invalid newline"}
		}
	}

	httpClient := e.clients.newContainerCredsClient(scheme)
	provider := endpointcreds.New(endpointURL, func(o *endpointcreds.Options) {
		o.HTTPClient = httpClient
		if authToken != "" {
			o.AuthorizationToken = authToken
		}
		if authFilePath != "" {
			o.AuthorizationTokenProvider = endpointcreds.TokenProviderFunc(func() (string, error) {
				contents, err := vfs.ReadFile(e.fsys, authFilePath)
				if err != nil {
					return "", errors.New("failed to read container authorization token file")
				}
				return string(contents), nil
			})
		}
	})
	return aws.NewCredentialsCache(provider), nil
}

func validateContainerFullURI(ctx context.Context, raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, &ConfigError{msg: "backup s3 credentials: AWS_CONTAINER_CREDENTIALS_FULL_URI is invalid"}
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, &ConfigError{msg: "backup s3 credentials: AWS_CONTAINER_CREDENTIALS_FULL_URI scheme must be http or https"}
	}
	if u.Scheme == "http" {
		host := u.Hostname()
		allowed, err := isAllowedContainerHost(ctx, host)
		if err != nil || !allowed {
			return nil, &ConfigError{msg: "backup s3 credentials: HTTP container credentials host must be loopback, ECS, or EKS metadata"}
		}
	}
	return u, nil
}

func isAllowedContainerHost(ctx context.Context, host string) (bool, error) {
	if addr, err := netip.ParseAddr(host); err == nil {
		return isAllowedContainerAddr(addr), nil
	}
	addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(addrs) == 0 {
		return false, err
	}
	for _, addr := range addrs {
		if !isAllowedContainerAddr(addr) {
			return false, nil
		}
	}
	return true, nil
}

func isAllowedContainerAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	return addr.IsLoopback() ||
		addr == ecsContainerIPv4 ||
		addr == eksContainerIPv4 ||
		addr == eksContainerIPv6
}

func (e credEnv) resolveSSO(cfg *config.SharedConfig) (aws.CredentialsProvider, error) {
	home := lookupString(e.lookup, "HOME")
	if home == "" {
		return nil, &ConfigError{msg: "backup s3 credentials: HOME must be set in LookupEnv for SSO token cache"}
	}
	if cfg.SSOSessionName != "" {
		if cfg.SSOSession == nil || cfg.SSOSession.SSORegion == "" || cfg.SSOSession.SSOStartURL == "" {
			return nil, &ConfigError{msg: "backup s3 credentials: incomplete sso_session configuration"}
		}
		if cfg.SSOAccountID == "" || cfg.SSORoleName == "" {
			return nil, &ConfigError{msg: "backup s3 credentials: SSO profile requires sso_account_id and sso_role_name"}
		}
		if cfg.SSORegion != "" && cfg.SSORegion != cfg.SSOSession.SSORegion {
			return nil, &ConfigError{msg: "backup s3 credentials: profile sso_region does not match sso_session"}
		}
		if cfg.SSOStartURL != "" && cfg.SSOStartURL != cfg.SSOSession.SSOStartURL {
			return nil, &ConfigError{msg: "backup s3 credentials: profile sso_start_url does not match sso_session"}
		}
		cachedPath := ssoCachedTokenPath(home, cfg.SSOSession.Name)
		ssoCfg := aws.Config{
			Region:     cfg.SSOSession.SSORegion,
			HTTPClient: e.clients.s3Client,
		}
		tokenProvider := ssocreds.NewSSOTokenProvider(ssooidc.NewFromConfig(ssoCfg), cachedPath)
		provider := ssocreds.New(sso.NewFromConfig(ssoCfg), cfg.SSOAccountID, cfg.SSORoleName, cfg.SSOSession.SSOStartURL, func(o *ssocreds.Options) {
			o.SSOTokenProvider = tokenProvider
			o.CachedTokenFilepath = cachedPath
		})
		return aws.NewCredentialsCache(provider), nil
	}
	if cfg.SSORegion == "" || cfg.SSOStartURL == "" || cfg.SSOAccountID == "" || cfg.SSORoleName == "" {
		return nil, &ConfigError{msg: "backup s3 credentials: incomplete legacy SSO profile configuration"}
	}
	cachedPath := ssoCachedTokenPath(home, cfg.SSOStartURL)
	ssoCfg := aws.Config{
		Region:     cfg.SSORegion,
		HTTPClient: e.clients.s3Client,
	}
	provider := ssocreds.New(sso.NewFromConfig(ssoCfg), cfg.SSOAccountID, cfg.SSORoleName, cfg.SSOStartURL, func(o *ssocreds.Options) {
		o.CachedTokenFilepath = cachedPath
	})
	return aws.NewCredentialsCache(provider), nil
}

func ssoCachedTokenPath(home, key string) string {
	sum := sha1.Sum([]byte(key))
	return filepath.Join(home, ".aws", "sso", "cache", hex.EncodeToString(sum[:])+".json")
}

func (e credEnv) resolveIMDSCreds() (aws.CredentialsProvider, error) {
	enableState := imds.ClientEnabled
	if raw := lookupString(e.lookup, "AWS_EC2_METADATA_DISABLED"); raw != "" {
		switch {
		case strings.EqualFold(raw, "true"):
			enableState = imds.ClientDisabled
		case strings.EqualFold(raw, "false"):
			enableState = imds.ClientEnabled
		default:
			return nil, &ConfigError{msg: "AWS_EC2_METADATA_DISABLED must be \"true\" or \"false\""}
		}
	}

	mode := imds.EndpointModeStateUnset
	if e.sharedCfg != nil {
		mode = e.sharedCfg.EC2IMDSEndpointMode
	}
	if raw := lookupString(e.lookup, "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE"); raw != "" {
		if err := mode.SetFromString(raw); err != nil {
			return nil, &ConfigError{msg: "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE must be \"IPv4\" or \"IPv6\""}
		}
	}

	endpoint := ""
	if e.sharedCfg != nil {
		endpoint = e.sharedCfg.EC2IMDSEndpoint
	}
	if raw := lookupString(e.lookup, "AWS_EC2_METADATA_SERVICE_ENDPOINT"); raw != "" {
		endpoint = raw
	}
	if endpoint != "" {
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, &ConfigError{msg: "AWS_EC2_METADATA_SERVICE_ENDPOINT must contain only scheme, host, and optional path"}
		}
		endpoint = u.String()
	} else if mode == imds.EndpointModeStateIPv6 {
		endpoint = defaultIMDSIPv6Endpoint
	} else {
		endpoint = defaultIMDSIPv4Endpoint
	}

	enableFallback := aws.UnknownTernary
	if e.sharedCfg != nil && e.sharedCfg.EC2IMDSv1Disabled != nil {
		if *e.sharedCfg.EC2IMDSv1Disabled {
			enableFallback = aws.FalseTernary
		} else {
			enableFallback = aws.TrueTernary
		}
	}
	if raw := lookupString(e.lookup, "AWS_EC2_METADATA_V1_DISABLED"); raw != "" {
		switch {
		case strings.EqualFold(raw, "true"):
			enableFallback = aws.FalseTernary
		case strings.EqualFold(raw, "false"):
			enableFallback = aws.TrueTernary
		default:
			return nil, &ConfigError{msg: "AWS_EC2_METADATA_V1_DISABLED must be \"true\" or \"false\""}
		}
	}

	// Pass ClientEnableState and a non-empty Endpoint explicitly so imds.New
	// never reads os.Getenv.
	imdsClient := imds.New(imds.Options{
		HTTPClient:        e.clients.newIMDSClient(),
		ClientEnableState: enableState,
		Endpoint:          endpoint,
		EnableFallback:    enableFallback,
	})
	return aws.NewCredentialsCache(ec2rolecreds.New(func(o *ec2rolecreds.Options) {
		o.Client = imdsClient
	})), nil
}
