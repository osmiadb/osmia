package dropfence_test

import (
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/dropfence"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestDropFenceSingleAndIdempotentRelease(t *testing.T) {
	var f dropfence.DropFence
	if f.Active() {
		t.Fatal("zero DropFence is active, want inactive")
	}
	f.Release(nil)
	var zero dropfence.Lease
	f.Release(&zero)
	if f.Active() {
		t.Fatal("DropFence became active after releasing nil/zero leases")
	}
	l := f.Acquire()
	copied := l
	if !f.Active() {
		t.Fatal("DropFence is inactive after Acquire, want active")
	}
	f.Release(nil)
	f.Release(&zero)
	if !f.Active() {
		t.Fatal("DropFence deactivated after releasing nil/zero lease")
	}
	f.Release(&l)
	if f.Active() {
		t.Fatal("DropFence is active after Release, want inactive")
	}
	f.Release(&l)
	f.Release(&copied)
	if f.Active() {
		t.Fatal("DropFence became active after releasing already-released lease or its copy")
	}
}

func TestDropFenceOverlappingLeases(t *testing.T) {
	var f dropfence.DropFence
	l1 := f.Acquire()
	l2 := f.Acquire()
	copied2 := l2
	l3 := f.Acquire()

	var zero dropfence.Lease
	f.Release(nil)
	f.Release(&zero)
	if !f.Active() {
		t.Fatal("DropFence deactivated after releasing nil/zero while leases held")
	}
	f.Release(&l2)
	if !f.Active() {
		t.Fatal("DropFence deactivated while l1 and l3 remain held")
	}
	// Releasing l2 again or releasing a copy must not affect l1 or l3.
	f.Release(&l2)
	f.Release(&copied2)
	if !f.Active() {
		t.Fatal("second Release of l2 or its copy deactivated DropFence while l1 and l3 remain held")
	}
	f.Release(&l1)
	if !f.Active() {
		t.Fatal("DropFence deactivated while l3 remains held")
	}
	f.Release(&l3)
	if f.Active() {
		t.Fatal("DropFence remained active after releasing all leases")
	}

	// Re-acquire after draining and release in reverse (LIFO) order.
	l4 := f.Acquire()
	l5 := f.Acquire()
	if !f.Active() {
		t.Fatal("DropFence did not reactivate on Acquire after draining")
	}
	f.Release(&l5)
	if !f.Active() {
		t.Fatal("DropFence deactivated while l4 remains held")
	}
	f.Release(&l4)
	if f.Active() {
		t.Fatal("DropFence remained active after releasing l4")
	}
}

func TestDropFenceIgnoresForeignLease(t *testing.T) {
	var a, b dropfence.DropFence
	la := a.Acquire()
	lb := b.Acquire()

	a.Release(&lb)
	if !a.Active() {
		t.Fatal("releasing b's lease deactivated a")
	}
	if !b.Active() {
		t.Fatal("failed foreign release deactivated b")
	}
	b.Release(&lb)
	if b.Active() {
		t.Fatal("b remained active after releasing its own lease")
	}
	a.Release(&la)
	if a.Active() {
		t.Fatal("a remained active after releasing its own lease")
	}
}
