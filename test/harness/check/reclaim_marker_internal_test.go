package check

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestDuplicateReclaimMarkerCommitFlagsTX2(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	recKey := func(tn keyspace.Tenant, m int64) []byte {
		prefix, err := keyspace.IdempotencyKeyPrefix(tn)
		if err != nil {
			t.Fatal(err)
		}
		return append(prefix, workload.ReclaimMarkerKey(m)...)
	}
	encodeCommit := func(lsn logentry.LSN, tn keyspace.Tenant, markers ...int64) history.Commit {
		muts := make([]logentry.Mutation, 0, len(markers))
		for _, m := range markers {
			muts = append(muts, logentry.TablePut{Key: recKey(tn, m), Value: []byte("v")})
		}
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(base.Add(time.Duration(lsn) * time.Second)), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return history.Commit{LSN: lsn, Data: data}
	}

	t.Run("two_reclaim_markers_in_one_commit", func(t *testing.T) {
		commits := []history.Commit{encodeCommit(1, keyspace.NoTenant(), 7, 8)}
		c, err := CheckRunTransactions(nil, commits, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		found := false
		for _, v := range c.Violations() {
			if v.Invariant == "TX-2" && strings.Contains(v.Message, "markers [7 8]") {
				found = true
			}
		}
		if !found {
			t.Fatalf("violations = %v, want TX-2 for duplicate reclaim markers [7 8] in one commit", c.Violations())
		}
	})

	t.Run("same_reclaim_marker_committed_twice", func(t *testing.T) {
		key := workload.ReclaimMarkerKey(9)
		ops := []history.Op{{
			ID:      0,
			Invoked: 0,
			Ended:   1,
			Outcome: history.OK,
			Request: &history.Request{
				Tenant: opt.Some("t-a"),
				Body: history.ExecuteTxRequest{
					Key:   opt.Some(key),
					Probe: opt.Some(history.KeyReuseExecuteTxProbe()),
					Steps: []history.Step{{SQL: "TRUNCATE TABLE t"}},
				},
			},
		}}
		tn := keyspace.ForTenant(1, "t-a")
		commits := []history.Commit{
			encodeCommit(1, tn, 9),
			encodeCommit(2, tn, 9),
		}
		c, err := CheckRunTransactions(ops, commits, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
		if err != nil {
			t.Fatalf("CheckRunTransactions: %v", err)
		}
		found := false
		for _, v := range c.Violations() {
			if v.Invariant == "TX-2" && strings.Contains(v.Message, "marker 9") && strings.Contains(v.Message, "committed 2 times") {
				found = true
			}
		}
		if !found {
			t.Fatalf("violations = %v, want TX-2 for reclaim marker 9 committed twice", c.Violations())
		}
	})
}
