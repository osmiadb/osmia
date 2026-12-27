//go:build osmiatest

package dbid

import (
	"bytes"
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestStoreLoadOrInitUsesTestportOverrideOnlyWhenAbsent(t *testing.T) {
	t.Cleanup(func() { testport.SetInitialDatabaseHistory(opt.None[ids.DatabaseHistory]()) })

	overrideDBID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-00000000abcd")
	if err != nil {
		t.Fatal(err)
	}
	overrideHistID, err := ids.ParseHistoryID("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	override, err := ids.NewDatabaseHistory(overrideDBID, 3, overrideHistID)
	if err != nil {
		t.Fatal(err)
	}
	testport.SetInitialDatabaseHistory(opt.Some(override))

	s := New()
	v := &stubView{catVer: 1, lsn: 2}
	ld := &stubLeader{ans: commitrequest.Answer{Kind: commitrequest.Committed, LSN: 3}}
	got, err := s.LoadOrInit(t.Context(), v, Committer{
		Leading: func() (shardcommit.Leader, error) {
			if !v.closed {
				t.Error("view must be closed before commit")
			}
			return ld, nil
		},
		Committed: func(context.Context, commitrequest.Answer) error { return nil },
	})
	if err != nil {
		t.Fatalf("LoadOrInit with override: %v", err)
	}
	if got != override {
		t.Fatalf("LoadOrInit with override = %v, want %v", got, override)
	}
	put, ok := ld.reqs[0].Mutations[0].(logentry.TablePut)
	rawOverride := override.Bytes()
	if !ok || !bytes.Equal(put.Key, keyspace.DatabaseIdKey()) || !bytes.Equal(put.Value, rawOverride[:]) {
		t.Fatalf("persisted mutation = %+v, want override bytes %x", ld.reqs[0].Mutations[0], rawOverride)
	}

	// Existing persisted value wins over override.
	existingDBID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	existingHistID, err := ids.ParseHistoryID("fedcba9876543210fedcba9876543210")
	if err != nil {
		t.Fatal(err)
	}
	existing, err := ids.NewDatabaseHistory(existingDBID, 5, existingHistID)
	if err != nil {
		t.Fatal(err)
	}
	rawExisting := existing.Bytes()
	s2 := New()
	ld2 := &stubLeader{}
	got2, err := s2.LoadOrInit(t.Context(), &stubView{val: rawExisting[:], found: true}, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld2, nil },
		Committed: shardcommit.CommittedOnly,
	})
	if err != nil || got2 != existing || ld2.commits != 0 {
		t.Fatalf("LoadOrInit existing with override = (%v, %v, commits=%d), want (%v, nil, 0)", got2, err, ld2.commits, existing)
	}

	// Invalid zero override fails without committing.
	testport.SetInitialDatabaseHistory(opt.Some(ids.DatabaseHistory{}))
	s3 := New()
	ld3 := &stubLeader{}
	if _, err := s3.LoadOrInit(t.Context(), &stubView{}, Committer{
		Leading:   func() (shardcommit.Leader, error) { return ld3, nil },
		Committed: shardcommit.CommittedOnly,
	}); err == nil || ld3.commits != 0 || s3.Get().IsSome() {
		t.Fatalf("LoadOrInit invalid override = (err=%v, commits=%d, some=%v), want error, 0 commits, None", err, ld3.commits, s3.Get().IsSome())
	}
}
