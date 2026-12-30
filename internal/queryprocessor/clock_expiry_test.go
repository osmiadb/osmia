package queryprocessor

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestAuthorizerExpiryUsesWallNotLeaderStamp(t *testing.T) {
	expiry := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	before := expiry.Add(-time.Millisecond)
	clk := &monoStepClock{wall: before}
	lc := adjudicator.NewLeaderClock(clk, opt.None[ids.Stamp]())

	raw, _, err := fencetoken.GenerateStaticToken(bytes.NewReader(bytes.Repeat([]byte{0x41}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(raw))
	tokName, err := authz.ParseTokenName("tok_exp")
	if err != nil {
		t.Fatal(err)
	}
	snap := staticAuthSnapshot(t, authz.TokenEntry{
		ID:         91,
		Name:       tokName,
		Role:       authz.RoleMonitor(),
		Digest:     authz.NewTokenDigest(sum),
		Generation: 1,
		ExpiresAt:  opt.Some(expiry),
	})
	p, af := auth.AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), clk.WallNow(), snap.WithAuthEnabled(true), nil)
	if af != nil {
		t.Fatalf("AuthenticateBearer(T-1ms): %v", af)
	}
	az := authorizer{clock: clk}
	load := func() (catalog.AuthSnapshot, error) { return snap, nil }

	// 1ms before T: succeeds.
	if _, _, err := az.verify(p, load); err != nil {
		t.Fatalf("verify(T-1ms): %v", err)
	}

	// Move W to T and advance LeaderClock stamp strictly past T.
	clk.mu.Lock()
	clk.wall = expiry
	clk.mu.Unlock()
	if st := lc.StampNow(); st < ids.StampOf(expiry) {
		t.Fatalf("LeaderClock.StampNow() = %d, want >= %d", st, ids.StampOf(expiry))
	}
	if _, _, err := az.verify(p, load); err == nil {
		t.Fatal("verify(T) succeeded, want TokenExpired")
	} else if af, ok := errors.AsType[*auth.AuthFailureError](err); !ok || af.Cause != authfailures.TokenExpired {
		t.Fatalf("verify(T) = %v, want TokenExpired", err)
	}

	// Move W back over T to T-1ms while LeaderClock stamp stays at or past T:
	// credential comparison uses W, so the request succeeds again.
	clk.mu.Lock()
	clk.wall = before
	clk.mu.Unlock()
	if st := lc.StampNow(); st < ids.StampOf(expiry) {
		t.Fatalf("LeaderClock.StampNow() moved backward to %d, want >= %d", st, ids.StampOf(expiry))
	}
	if _, _, err := az.verify(p, load); err != nil {
		t.Fatalf("verify(T-1ms after wall stepped back while stamp >= T): %v", err)
	}
}

func staticAuthSnapshot(t *testing.T, te authz.TokenEntry) catalog.AuthSnapshot {
	t.Helper()
	kv := map[string][]byte{}
	rec := catalog.TokenRecord{
		Name:       te.Name,
		Role:       te.Role,
		Digest:     te.Digest,
		Generation: te.Generation,
		CreatedAt:  time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
		ExpiresAt:  te.ExpiresAt,
	}
	val, err := catalog.EncodeTokenRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	hval, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: te.ID})
	if err != nil {
		t.Fatal(err)
	}
	kv[string(catalog.TokenKey(te.ID))] = val
	kv[string(catalog.TokenHashKey(te.Digest))] = hval
	scan := catalog.Scan(func(lower, upper []byte, fn func(key, value []byte) error) error {
		for k, v := range kv {
			kb := []byte(k)
			if string(kb) >= string(lower) && (len(upper) == 0 || string(kb) < string(upper)) {
				if err := fn(kb, v); err != nil {
					return err
				}
			}
		}
		return nil
	})
	snap, err := catalog.LoadAuthSnapshot(scan)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}
