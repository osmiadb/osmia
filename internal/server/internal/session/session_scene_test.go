//go:build osmiatest

package session

import (
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestOnCatalogAppliedExpiredTokenReportsExpiryScene(t *testing.T) {
	now := clock.WallOf(time.Date(2027, 1, 1, 0, 5, 0, 0, time.UTC))
	p, te := makePrincipal(t, 42, "exp_on_cat", 1, authz.RoleAdmin(), opt.Some(now.Time()))
	r := New(clock.Real{})
	snap := stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{42: te}}
	r.SeedSnapshot(snap)

	var evicted error
	unreg, err := r.RegisterStream(StreamConsume, p, now.Add(-time.Second), func(e error) { evicted = e }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer unreg()

	beforeTokChg := testport.SceneCount(testport.AuthStreamEvictedOnTokenChange)
	beforeExpiry := testport.SceneCount(testport.AuthStreamEvictedOnExpiry)
	beforeRevoke := testport.SceneCount(testport.AuthConsumeEvictedOnRevoke)

	// Unchanged token snapshot delivered at expiresAt must attribute expiry, not token change.
	r.OnCatalogApplied(snap, 2, now)

	assertDBReason(t, evicted, reasons.Unauthenticated)
	if af, ok := errors.AsType[*auth.AuthFailureError](evicted); !ok || af.Cause != authfailures.TokenExpired {
		t.Fatalf("evicted = %v, want AuthFailureError{Cause: %v}", evicted, authfailures.TokenExpired)
	}
	if got := testport.SceneCount(testport.AuthStreamEvictedOnExpiry) - beforeExpiry; got != 1 {
		t.Errorf("AuthStreamEvictedOnExpiry delta = %d, want 1", got)
	}
	if got := testport.SceneCount(testport.AuthStreamEvictedOnTokenChange) - beforeTokChg; got != 0 {
		t.Errorf("AuthStreamEvictedOnTokenChange delta = %d, want 0", got)
	}
	if got := testport.SceneCount(testport.AuthConsumeEvictedOnRevoke) - beforeRevoke; got != 0 {
		t.Errorf("AuthConsumeEvictedOnRevoke delta = %d, want 0", got)
	}
}

func TestOnCatalogAppliedIssuerChangeReportsJWTIssuerScene(t *testing.T) {
	now := clock.WallOf(time.Date(2027, 1, 1, 0, 5, 0, 0, time.UTC))
	p, iss := makeJWTPrincipal(t, 77, "iss_evict", 1, authz.RoleAdmin(), now.Add(time.Hour).Time())
	r := New(clock.Real{})
	r.SeedSnapshot(stubSnap{enabled: true, issuers: map[ids.ObjectID]authz.IssuerEntry{77: iss}})

	var evicted error
	unreg, err := r.RegisterStream(StreamConsume, p, now, func(e error) { evicted = e }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer unreg()

	beforeIssuer := testport.SceneCount(testport.JWTStreamEvictedOnIssuerChange)
	beforeTokChg := testport.SceneCount(testport.AuthStreamEvictedOnTokenChange)

	altered := iss
	altered.Generation = 2
	r.OnCatalogApplied(stubSnap{enabled: true, issuers: map[ids.ObjectID]authz.IssuerEntry{77: altered}}, 2, now)

	assertDBReason(t, evicted, reasons.Unauthenticated)
	if af, ok := errors.AsType[*auth.AuthFailureError](evicted); !ok || af.Cause != authfailures.IssuerUnknown {
		t.Fatalf("evicted = %v, want AuthFailureError{Cause: %v}", evicted, authfailures.IssuerUnknown)
	}
	if got := testport.SceneCount(testport.JWTStreamEvictedOnIssuerChange) - beforeIssuer; got != 1 {
		t.Errorf("JWTStreamEvictedOnIssuerChange delta = %d, want 1", got)
	}
	if got := testport.SceneCount(testport.AuthStreamEvictedOnTokenChange) - beforeTokChg; got != 0 {
		t.Errorf("AuthStreamEvictedOnTokenChange delta = %d, want 0", got)
	}
}
