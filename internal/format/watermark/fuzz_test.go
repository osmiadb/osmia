package watermark_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecode(f *testing.F) {
	dbHist := mustHistory(f, "019512ef-0000-7000-8000-000000000001", 3, "0123456789abcdef0123456789abcdef")
	noTenant, err := watermark.Encode(watermark.Token{
		DatabaseHistory: dbHist,
		Partition:       keyspace.NoTenant(),
		Pos: watermark.Pos{
			LSN:            1,
			RefLSN:         opt.None[logentry.LSN](),
			CatalogVersion: 2,
			ShardMapEpoch:  3,
		},
	})
	if err != nil {
		f.Fatal(err)
	}
	withTenant, err := watermark.Encode(watermark.Token{
		DatabaseHistory: dbHist,
		Partition:       keyspace.ForTenant(42, "tenant_a.1:b-2"),
		Pos: watermark.Pos{
			LSN:            99,
			RefLSN:         opt.Some(logentry.LSN(12)),
			CatalogVersion: 7,
			ShardMapEpoch:  4,
		},
	})
	if err != nil {
		f.Fatal(err)
	}
	_, maxToken := mustMaxToken(f, dbHist)
	f.Add("")
	f.Add("bad")
	f.Add(noTenant)
	f.Add(withTenant)
	f.Add(withTenant + "A")
	f.Add(maxToken)
	f.Add(maxToken + "A")

	f.Fuzz(func(t *testing.T, s string) {
		var tok watermark.Token
		var decErr error
		fuzzcheck.Alloc(t, len(s), func() {
			tok, decErr = watermark.Decode(s)
		})
		if decErr != nil {
			return
		}
		again, err := watermark.Encode(tok)
		if err != nil {
			t.Fatalf("Encode of decoded token failed: %v", err)
		}
		if again != s {
			t.Fatalf("non-canonical watermark encoding: decoded token re-encoded to length %d, input length %d", len(again), len(s))
		}
	})
}
