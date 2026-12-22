package catalog

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecodeRoleRecord(f *testing.F) {
	admin := RoleRecord{Name: authz.RoleAdmin(), BuiltIn: true}
	r := RoleRecord{Name: mustRole(f, "app_server"), MemberOf: []authz.RoleName{authz.RoleReadAll(), mustRole(f, "base")}}
	for _, rec := range []RoleRecord{admin, r} {
		if b, err := EncodeRoleRecord(rec); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec RoleRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeRoleRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeRoleRecord(rec)
		if err != nil {
			t.Fatalf("EncodeRoleRecord: %v", err)
		}
		got, err := DecodeRoleRecord(again)
		if err != nil {
			t.Fatalf("re-decode RoleRecord: %v", err)
		}
		if got.Name != rec.Name || got.BuiltIn != rec.BuiltIn {
			t.Fatalf("round-trip mismatch: %+v vs %+v", got, rec)
		}
	})
}

func FuzzDecodeGrantRecord(f *testing.F) {
	g1 := GrantRecord{Role: mustRole(f, "r"), Privilege: authz.PrivCreateSchema, Target: GrantTarget{Kind: GrantTargetInstance}}
	g2 := GrantRecord{Role: mustRole(f, "r"), Privilege: authz.PrivSelect, Target: GrantTarget{Kind: GrantTargetTable, Schema: mustValidName(f, "public"), Object: mustValidName(f, "t")}}
	for _, g := range []GrantRecord{g1, g2} {
		if b, err := EncodeGrantRecord(g); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var g GrantRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			g, err = DecodeGrantRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeGrantRecord(g)
		if err != nil {
			t.Fatalf("EncodeGrantRecord: %v", err)
		}
		got, err := DecodeGrantRecord(again)
		if err != nil || got != g {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, g)
		}
	})
}

func FuzzDecodeTokenRecord(f *testing.F) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	digest := authz.NewTokenDigest(sha256.Sum256([]byte("seed")))
	for _, rec := range []TokenRecord{
		{Name: mustToken(f, "t1"), Role: authz.RoleAdmin(), Digest: digest, CreatedAt: now, Generation: 1},
		{Name: mustToken(f, "t2"), Role: mustRole(f, "app"), Digest: digest, CreatedAt: now, ExpiresAt: opt.Some(now.Add(time.Hour)), Generation: 5},
	} {
		if b, err := EncodeTokenRecord(rec); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec TokenRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeTokenRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeTokenRecord(rec)
		if err != nil {
			t.Fatalf("EncodeTokenRecord: %v", err)
		}
		got, err := DecodeTokenRecord(again)
		if err != nil || got != rec {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, rec)
		}
	})
}

func FuzzDecodeTokenHashRecord(f *testing.F) {
	if b, err := EncodeTokenHashRecord(TokenHashRecord{TokenID: 9}); err == nil {
		f.Add(b)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec TokenHashRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = DecodeTokenHashRecord(data)
		})
		if err != nil {
			return
		}
		again, err := EncodeTokenHashRecord(rec)
		if err != nil {
			t.Fatalf("EncodeTokenHashRecord: %v", err)
		}
		got, err := DecodeTokenHashRecord(again)
		if err != nil || got != rec {
			t.Fatalf("round-trip mismatch: (%+v, %v) vs %+v", got, err, rec)
		}
	})
}
