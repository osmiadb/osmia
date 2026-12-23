package checkcore

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// CredentialIncarnation records non-secret identity metadata for an
// authenticated request so authorization checks never inspect token bytes or
// digests.
type CredentialIncarnation struct {
	TokenID    opt.Val[ids.ObjectID]
	Generation opt.Val[authz.TokenGeneration]
	ExpiresAt  opt.Val[time.Time]
	RoleNames  []string
}

// AuthObservation captures the non-secret credential incarnation and catalog /
// clock context observed for one operation.
type AuthObservation struct {
	Credential      CredentialIncarnation
	CatalogVersion  logentry.LSN
	ObservedAt      time.Time
	TokenLive       bool
	PrivilegeDenied bool
}

// DenialBasis identifies the observed evidence justifying a pre-execution
// PERMISSION_DENIED or UNAUTHENTICATED outcome. Zero value means unverified.
type DenialBasis uint8

const (
	DenialBasisInvalid DenialBasis = iota
	DenialBasisTokenNotLive
	DenialBasisTokenExpired
	DenialBasisInsufficientPrivilege
)

// AuthDenial records a pre-execution PERMISSION_DENIED or UNAUTHENTICATED
// decision verified by authcheck and shared with idempotency TX-6 checks.
type AuthDenial struct {
	Code   string
	Reason string
	Basis  DenialBasis
}

// IsVerified reports whether d carries concrete observed denial evidence.
func (d AuthDenial) IsVerified() bool {
	return d.Basis != DenialBasisInvalid
}
