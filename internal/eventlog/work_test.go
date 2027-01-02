package eventlog

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestWorkEventTruncateAndPurgeFlatOverEvents(t *testing.T) {
	sizes := workmeter.Sizes{Small: 100, Large: 1000}
	const evID ids.ObjectID = 81
	tn := keyspace.ForTenant(testTenantType, "bulk")

	run := func(t *testing.T, warm, purge bool, n int) (reads, muts uint64) {
		t.Helper()
		var outR, outM uint64
		synctest.Test(t, func(t *testing.T) {
			m := newMemEventStore(16 << 20)
			for i := range n {
				if _, err := m.exec(t, makeEventEmit(evID, tn, byte(i), 16, commitrequest.EventLimits{})); err != nil {
					t.Fatal(err)
				}
			}
			if !warm {
				m.resetCache()
			}
			m.reads, m.readKeys = 0, 0
			var op commitrequest.DomainOp = commitrequest.EventTruncate{Event: evID, Tenant: tn}
			if purge {
				op = commitrequest.EventPurgeTenant{Event: evID, TenantTypeID: testTenantType, Tenant: "bulk"}
			}
			dec, err := m.exec(t, op)
			if err != nil {
				t.Fatal(err)
			}
			if !warm && m.readKeys == 0 {
				t.Fatal("cold truncate/purge performed 0 KV reads")
			}
			// Warm EventEmit populates shard stats, stream end, and tenant stats;
			// only EventDiffPendingKey (1 point lookup) remains cold on first truncate/purge.
			if warm && m.readKeys != 1 {
				t.Fatalf("warm truncate/purge performed %d KV reads, want 1 (EventDiffPendingKey only)", m.readKeys)
			}
			outR, outM = uint64(m.readKeys), uint64(len(dec.Mutations))
		})
		return outR, outM
	}

	for _, tc := range []struct {
		name  string
		warm  bool
		purge bool
	}{
		{"truncate_cold", false, false},
		{"truncate_warm", true, false},
		{"purge_cold", false, true},
		{"purge_warm", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workmeter.Check(t, tc.name+" KV reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				r, _ := run(t, tc.warm, tc.purge, n)
				return r
			})
			workmeter.Check(t, tc.name+" mutations", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				_, m := run(t, tc.warm, tc.purge, n)
				return m
			})
		})
	}
}
