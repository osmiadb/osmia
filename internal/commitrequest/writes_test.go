package commitrequest_test

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// dlqOp is a REDRIVE or a deletion from a DLQ of the events items.
type dlqOp func(items []commitrequest.DeadLetter) interface{ MaxWrites() (int, error) }

var dlqOps = map[string]dlqOp{
	"redrive": func(items []commitrequest.DeadLetter) interface{ MaxWrites() (int, error) } {
		return commitrequest.ConsumerRedrive{Stream: 1, Consumer: 2, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "acme"), Items: items}
	},
	"delete": func(items []commitrequest.DeadLetter) interface{ MaxWrites() (int, error) } {
		return commitrequest.ConsumerDeleteDLQ{Stream: 1, Consumer: 2, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "acme"), Items: items}
	},
}

// The bound of a REDRIVE and of a deletion from a DLQ grows by the same
// number of bytes for each event, whatever its time and its event ID, on top
// of what the operation writes once.
func TestTheBoundOfADLQOperationGrowsWithItsEvents(t *testing.T) {
	for name, op := range dlqOps {
		bound := func(items []commitrequest.DeadLetter) int {
			t.Helper()
			n, err := op(items).MaxWrites()
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		base := bound(nil)
		one := bound([]commitrequest.DeadLetter{{DeadLetteredAt: 1, EventID: [16]byte{1}}})
		three := bound([]commitrequest.DeadLetter{{DeadLetteredAt: -5}, {DeadLetteredAt: 1 << 60, EventID: [16]byte{15: 0xff}}, {}})
		if base <= 0 || one <= base || three-base != 3*(one-base) {
			t.Errorf("%s: the bounds of 0, 1, and 3 events are %d, %d, and %d, want a base and one step for each event", name, base, one, three)
		}
	}
}

// The bound fails for a tenant ID that a key cannot hold.
func TestTheBoundOfADLQOperationRefusesATenantThatNoKeyHolds(t *testing.T) {
	for name, op := range map[string]interface{ MaxWrites() (int, error) }{
		"redrive": commitrequest.ConsumerRedrive{Stream: 1, Consumer: 2, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a\x00b")},
		"delete":  commitrequest.ConsumerDeleteDLQ{Stream: 1, Consumer: 2, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a\x00b")},
	} {
		if _, err := op.MaxWrites(); err == nil {
			t.Errorf("%s: the bound of a tenant ID with the byte 0 has no error", name)
		}
	}
}

// The bound of a SEEK counts its events: it grows with the size of the
// tenant ID by more than MaxSeekEvents bytes for each byte, for the keys of
// the events that the SEEK gives, and fails for a tenant ID that a key
// cannot hold.
func TestTheBoundOfASeekCountsItsEvents(t *testing.T) {
	bound := func(tenant string) int {
		t.Helper()
		n, err := commitrequest.ConsumerSeek{Stream: 1, Consumer: 2, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), tenant), To: commitrequest.SeekEarliest}.MaxWrites()
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	short, long := bound("a"), bound("ab")
	if short <= 0 || long-short <= commitrequest.MaxSeekEvents() {
		t.Errorf("the bounds of a SEEK of the tenant IDs a and ab are %d and %d, want a step of more than %d", short, long, commitrequest.MaxSeekEvents())
	}
	if _, err := (commitrequest.ConsumerSeek{Stream: 1, Consumer: 2, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a\x00b")}).MaxWrites(); err == nil {
		t.Error("the bound of a SEEK of a tenant ID with the byte 0 has no error")
	}
}

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1
