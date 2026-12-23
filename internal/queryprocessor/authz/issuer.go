package authz

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"unicode/utf8"
	"unique"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// IssuerGeneration counts alterations of one token issuer ID. Valid issuers
// start at generation 1. A dropped and recreated issuer receives a new ID
// starting at generation 1. It is distinct from static TokenGeneration.
type IssuerGeneration uint64

// IssuerClaim is a validated non-empty JWT iss claim value.
type IssuerClaim struct{ s string }

// ParseIssuerClaim validates s as a non-empty valid UTF-8 iss claim value.
func ParseIssuerClaim(s string) (IssuerClaim, error) {
	if err := checkNonEmptyUTF8("issuer claim", s); err != nil {
		return IssuerClaim{}, err
	}
	return IssuerClaim{s: s}, nil
}

// String returns the issuer claim string.
func (c IssuerClaim) String() string { return c.s }

// IsZero reports whether c is the zero IssuerClaim.
func (c IssuerClaim) IsZero() bool { return c.s == "" }

// Audience is a validated non-empty JWT aud claim value.
type Audience struct{ s string }

// ParseAudience validates s as a non-empty valid UTF-8 aud claim value.
func ParseAudience(s string) (Audience, error) {
	if err := checkNonEmptyUTF8("audience", s); err != nil {
		return Audience{}, err
	}
	return Audience{s: s}, nil
}

// String returns the audience string.
func (a Audience) String() string { return a.s }

// IsZero reports whether a is the zero Audience.
func (a Audience) IsZero() bool { return a.s == "" }

// ClaimKey is a validated non-empty top-level JWT claim key name.
type ClaimKey struct{ s string }

// ParseClaimKey validates s as a non-empty valid UTF-8 JWT claim key.
func ParseClaimKey(s string) (ClaimKey, error) {
	if err := checkNonEmptyUTF8("claim key", s); err != nil {
		return ClaimKey{}, err
	}
	return ClaimKey{s: s}, nil
}

// String returns the claim key string.
func (k ClaimKey) String() string { return k.s }

// IsZero reports whether k is the zero ClaimKey.
func (k ClaimKey) IsZero() bool { return k.s == "" }

func checkNonEmptyUTF8(field, s string) error {
	if s == "" {
		return errors.New(field + " must not be empty")
	}
	if !utf8.ValidString(s) {
		return errors.New(field + " must be valid UTF-8")
	}
	return nil
}

// JWKSURL is a validated JWKS endpoint URL. It permits https, or http only
// when the hostname is literal localhost, 127.0.0.0/8, or ::1. It forbids
// userinfo, fragments, and empty hostnames.
type JWKSURL struct{ raw string }

// ParseJWKSURL validates raw and returns a JWKSURL. It never wraps
// net/url.Parse errors so invalid URL input is not quoted in errors.
func ParseJWKSURL(raw string) (JWKSURL, error) {
	if err := checkNonEmptyUTF8("JWKS URL", raw); err != nil {
		return JWKSURL{}, err
	}
	u, err := url.Parse(raw)
	if err != nil {
		return JWKSURL{}, errors.New("JWKS URL is invalid")
	}
	if u.User != nil {
		return JWKSURL{}, errors.New("JWKS URL must not include userinfo")
	}
	if u.Fragment != "" || u.RawFragment != "" || strings.ContainsRune(raw, '#') {
		return JWKSURL{}, errors.New("JWKS URL must not include a fragment")
	}
	host := u.Hostname()
	if host == "" {
		return JWKSURL{}, errors.New("JWKS URL requires a hostname")
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !isLoopbackJWKSURLHost(host) {
			return JWKSURL{}, errors.New("JWKS URL must use https, or http only on localhost, 127.0.0.0/8, or ::1")
		}
	default:
		return JWKSURL{}, errors.New("JWKS URL must use https, or http only on localhost, 127.0.0.0/8, or ::1")
	}
	return JWKSURL{raw: u.String()}, nil
}

func isLoopbackJWKSURLHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.Zone() == "" && !ip.Is4In6() && ip.IsLoopback()
}

// String returns the validated JWKS URL string.
func (u JWKSURL) String() string { return u.raw }

// IsZero reports whether u is the zero JWKSURL.
func (u JWKSURL) IsZero() bool { return u.raw == "" }

// SubjectMaxBytes is the maximum UTF-8 byte length of a JWT subject or token
// issuer subject pin. It reuses keyspace.FenceCallerSubjectMaxBytes as the
// single source of truth.
const SubjectMaxBytes = keyspace.FenceCallerSubjectMaxBytes

// Subject holds a validated JWT sub claim or token issuer subject pin inside a
// unique.Handle[string] so fmt verbs cannot print its raw bytes even when
// nested inside another struct. Its String and GoString methods return a fixed
// redacted marker. msgcheck taints Subject and any string extracted via
// CatalogText so subjects never reach errors or non-audit logs. Only ForAudit
// (restricted by msgcheck to internal/queryprocessor) produces an AuditSubject
// suitable for audit events.
type Subject struct{ h unique.Handle[string] }

// ParseSubject validates that s is non-empty valid UTF-8 of at most
// SubjectMaxBytes bytes and returns a Subject.
func ParseSubject(s string) (Subject, error) {
	if err := checkNonEmptyUTF8("subject", s); err != nil {
		return Subject{}, err
	}
	if len(s) > SubjectMaxBytes {
		return Subject{}, fmt.Errorf("subject has %d bytes, more than the limit of %d bytes", len(s), SubjectMaxBytes)
	}
	return Subject{h: unique.Make(s)}, nil
}

// EqualString reports whether s equals raw byte for byte. A zero Subject
// always returns false.
func (s Subject) EqualString(raw string) bool {
	if s.IsZero() {
		return false
	}
	return s.h.Value() == raw
}

// CatalogText returns the underlying subject text for catalog persistence,
// tenant fence encoding, and system.token_issuers rendering. msgcheck taints
// callers of CatalogText because its receiver Subject is a data type.
func (s Subject) CatalogText() string {
	if s.IsZero() {
		return ""
	}
	return s.h.Value()
}

// ForAudit returns an AuditSubject carrying s for audit log events. msgcheck
// restricts calls to internal/queryprocessor.
func (s Subject) ForAudit() AuditSubject { return AuditSubject{s: s.CatalogText()} }

// IsZero reports whether s is the zero Subject.
func (s Subject) IsZero() bool { return s.h == (unique.Handle[string]{}) }

// String returns a fixed redacted text, never the subject bytes.
func (Subject) String() string { return redacted }

// GoString returns a fixed redacted text, never the subject bytes.
func (Subject) GoString() string { return redacted }

// AuditSubject wraps a validated JWT subject solely for audit log emission.
// It implements dberr.Named and can be constructed only by
// (Subject).ForAudit inside internal/queryprocessor.
type AuditSubject struct{ s string }

// String returns the subject text for audit output.
func (a AuditSubject) String() string { return a.s }

// IdentName returns the subject text for audit log fields.
func (a AuditSubject) IdentName() string { return a.s }

// IssuerTenantBinding binds JWTs from an issuer to one tenant type and the
// top-level claim supplying the tenant ID.
type IssuerTenantBinding struct {
	TypeID   ids.TenantTypeID
	TypeName string
	BaseKind types.Kind
	Claim    ClaimKey
}

// IssuerEntry is the catalog record of a registered external JWT token issuer.
type IssuerEntry struct {
	ID            ids.ObjectID
	Name          IssuerName
	Issuer        IssuerClaim
	JWKSURL       JWKSURL
	Audience      Audience
	Subject       opt.Val[Subject]
	Roles         []RoleName
	RoleClaim     opt.Val[ClaimKey]
	TenantBinding opt.Val[IssuerTenantBinding]
	Generation    IssuerGeneration
}
