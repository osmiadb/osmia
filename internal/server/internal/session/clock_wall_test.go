package session

import (
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

func TestSessionExpiryAtBoundaryAndAfterBackwardWallStep(t *testing.T) {
	expiry := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	before := clock.WallOf(expiry.Add(-time.Millisecond))
	atExpiry := clock.WallOf(expiry)

	p, te := makePrincipal(t, 501, "sess_exp", 1, authz.RoleAdmin(), opt.Some(expiry))
	r := New(clock.Real{})
	r.SeedSnapshot(stubSnap{enabled: true, tokens: map[ids.ObjectID]authz.TokenEntry{501: te}})

	var evicted error
	unreg, err := r.RegisterStream(StreamTransaction, p, before, func(e error) { evicted = e }, nil)
	if err != nil {
		t.Fatalf("RegisterStream(T-1ms): %v", err)
	}
	defer unreg()

	r.ExpireAt(atExpiry)
	if af, ok := errors.AsType[*auth.AuthFailureError](evicted); !ok || af.Cause != authfailures.TokenExpired {
		t.Fatalf("evicted at T = %v, want TokenExpired", evicted)
	}

	// Wall clock steps back over T to T-1ms: registering succeeds again.
	unreg2, err := r.RegisterStream(StreamTransaction, p, before, nil, nil)
	if err != nil {
		t.Fatalf("RegisterStream(T-1ms after backward wall step): %v", err)
	}
	unreg2()
}
