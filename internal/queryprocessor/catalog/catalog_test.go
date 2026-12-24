package catalog

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// state is a state of the catalog in memory, which counts its reads.
type state struct {
	values map[string][]byte
	reads  int
}

// stateWith returns a state with the namespace public, whose definition has
// the ID PublicID.
func stateWith(t *testing.T) *state {
	t.Helper()
	descriptor, err := EncodeDescriptor(&Namespace{ID: PublicID})
	if err != nil {
		t.Fatal(err)
	}
	target, err := EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: PublicID})
	if err != nil {
		t.Fatal(err)
	}
	return &state{values: map[string][]byte{
		string(DescriptorKey(PublicID)):          descriptor,
		string(NameKey(NoNamespace, PublicName)): target,
	}}
}

func (s *state) get(key []byte) ([]byte, bool, error) {
	s.reads++
	v, ok := s.values[string(key)]
	return v, ok, nil
}

// A Version reads and decodes an object at its first use, and gives the
// decoded object at each later use, also to another snapshot of the
// version. It keeps no name that no object has.
func TestAVersionDecodesEachObjectOnce(t *testing.T) {
	vs := NewVersions()
	v := vs.Take(3)
	first, second := stateWith(t), stateWith(t)
	for _, s := range []*state{first, second} {
		r := v.Reader(s.get)
		target, found, err := r.Name(NoNamespace, PublicName)
		if err != nil || !found || target != (NameTarget{Kind: KindNamespace, ID: PublicID}) {
			t.Fatalf("the name public gives %+v, %t, %v", target, found, err)
		}
		d, found, err := r.Descriptor(PublicID)
		if err != nil || !found || d.Object() != target {
			t.Fatalf("the definition of public gives %v, %t, %v", d, found, err)
		}
		if _, found, err := r.Name(NoNamespace, "none"); found || err != nil {
			t.Fatalf("the name none gives %t, %v, want no object", found, err)
		}
	}
	if first.reads != 3 || second.reads != 1 {
		t.Errorf("the first snapshot read %d keys and the second %d, want 3 and 1: the second reads only the name that no object has", first.reads, second.reads)
	}
	if v.Version() != 3 {
		t.Errorf("the version is %d, want 3", v.Version())
	}
	vs.Release(v)
}

// Versions keeps the newest version, and each version that a snapshot
// holds. A version older than the newest one is dropped when no snapshot
// holds it, and a version that a snapshot takes again after that is a new
// one, which decodes again.
func TestVersionsKeepsTheNewestVersionAndTheHeldOnes(t *testing.T) {
	vs := NewVersions()
	check := func(when string, want int) {
		t.Helper()
		if n := vs.Len(); n != want {
			t.Errorf("%s, Versions keeps %d versions, want %d", when, n, want)
		}
	}
	check("at first", 0)
	a := vs.Take(5)
	b := vs.Take(5)
	if a != b {
		t.Fatal("two snapshots of the version 5 got two versions")
	}
	check("after two snapshots of the version 5", 1)
	vs.Release(a)
	vs.Release(b)
	check("after their ends, the version 5 is the newest", 1)
	if c := vs.Take(5); c != a {
		t.Error("a later snapshot of the newest version got another version")
	} else {
		vs.Release(c)
	}

	held := vs.Take(5)
	newer := vs.Take(8)
	check("while a snapshot holds the version 5 and another the version 8", 2)
	vs.Release(held)
	check("after the end of the snapshot of the version 5", 1)
	vs.Release(newer)
	check("after the end of the snapshot of the version 8, the newest", 1)

	// A snapshot that took its view before the version 8, and takes its
	// catalog after it, gets a version 5 of its own.
	late := vs.Take(5)
	if late == a {
		t.Error("a snapshot of the dropped version 5 got the dropped version")
	}
	check("while a late snapshot holds the version 5", 2)
	vs.Release(late)
	check("after the end of the late snapshot", 1)

	newest := vs.Take(9)
	check("after a snapshot of the version 9, with no holder of the version 8", 1)
	vs.Release(newest)
	if v := vs.Take(logentry.LSN(9)); v != newest {
		t.Error("the newest version 9 was dropped after its last holder ended")
	} else {
		vs.Release(v)
	}
}

// Versions keeps at most one version more than the snapshots that hold
// one. Each of 1,000 snapshots holds a version of its own, and a snapshot of
// a newer version ends: Versions keeps 1,001 versions, and a take never
// fails. When the holders end, it keeps only the newest version.
func TestVersionsKeepsOneVersionMoreThanTheHolders(t *testing.T) {
	const holders = 1000
	vs := NewVersions()
	held := make([]*Version, holders)
	for i := range held {
		held[i] = vs.Take(logentry.LSN(i + 1))
	}
	vs.Release(vs.Take(holders + 1))
	if n := vs.Len(); n != holders+1 {
		t.Errorf("with %d holders of older versions, Versions keeps %d versions, want %d", holders, n, holders+1)
	}
	for _, v := range held {
		vs.Release(v)
	}
	if n := vs.Len(); n != 1 {
		t.Errorf("after the ends of the holders, Versions keeps %d versions, want 1", n)
	}
}

func TestVersionLazyCachesRetryAfterScanErrorAndCacheZeroValues(t *testing.T) {
	vs := NewVersions()
	v := vs.Take(1)
	defer vs.Release(v)

	calls := 0
	failErr := context.Canceled
	var scan Scan = func(lower, upper []byte, fn func(key, value []byte) error) error {
		calls++
		if failErr != nil {
			return failErr
		}
		return nil
	}

	if _, err := v.Bytes(scan); !errors.Is(err, context.Canceled) {
		t.Fatalf("first Bytes err = %v, want context.Canceled", err)
	}
	if _, err := v.HasSharedTables(scan); !errors.Is(err, context.Canceled) {
		t.Fatalf("first HasSharedTables err = %v, want context.Canceled", err)
	}
	if _, err := v.TenantTypeIDs(scan); !errors.Is(err, context.Canceled) {
		t.Fatalf("first TenantTypeIDs err = %v, want context.Canceled", err)
	}
	if _, err := v.TenantTypeNames(scan); !errors.Is(err, context.Canceled) {
		t.Fatalf("first TenantTypeNames err = %v, want context.Canceled", err)
	}
	if calls != 4 {
		t.Fatalf("failed scans called %d times, want 4", calls)
	}

	failErr = nil
	if n, err := v.Bytes(scan); err != nil || n != 0 {
		t.Fatalf("retry Bytes = (%d, %v), want (0, nil)", n, err)
	}
	if has, err := v.HasSharedTables(scan); err != nil || has {
		t.Fatalf("retry HasSharedTables = (%v, %v), want (false, nil)", has, err)
	}
	if ids, err := v.TenantTypeIDs(scan); err != nil || len(ids) != 0 {
		t.Fatalf("retry TenantTypeIDs = (%v, %v), want (empty, nil)", ids, err)
	}
	if names, err := v.TenantTypeNames(scan); err != nil || len(names) != 0 {
		t.Fatalf("retry TenantTypeNames = (%v, %v), want (empty, nil)", names, err)
	}
	wantRetryCalls := 4 + len(SizeSpans()) + 3
	if calls != wantRetryCalls {
		t.Fatalf("retry scans called %d times, want %d", calls, wantRetryCalls)
	}

	// Zero-value successes remain cached and do not invoke scan again.
	if n, err := v.Bytes(scan); err != nil || n != 0 {
		t.Fatalf("cached Bytes = (%d, %v), want (0, nil)", n, err)
	}
	if has, err := v.HasSharedTables(scan); err != nil || has {
		t.Fatalf("cached HasSharedTables = (%v, %v), want (false, nil)", has, err)
	}
	if ids, err := v.TenantTypeIDs(scan); err != nil || len(ids) != 0 {
		t.Fatalf("cached TenantTypeIDs = (%v, %v), want (empty, nil)", ids, err)
	}
	if names, err := v.TenantTypeNames(scan); err != nil || len(names) != 0 {
		t.Fatalf("cached TenantTypeNames = (%v, %v), want (empty, nil)", names, err)
	}
	if calls != wantRetryCalls {
		t.Fatalf("cached reads called scan %d times total, want %d", calls, wantRetryCalls)
	}
}

func TestVersionTenantTypeNamesCachesPerVersion(t *testing.T) {
	const typeID ObjectID = 7
	nsDesc, err := EncodeDescriptor(&Namespace{ID: PublicID})
	if err != nil {
		t.Fatal(err)
	}
	nsTarget, err := EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: PublicID})
	if err != nil {
		t.Fatal(err)
	}
	typeDesc, err := EncodeDescriptor(&NominalType{ID: typeID, Base: types.Of(types.String), IsTenant: true})
	if err != nil {
		t.Fatal(err)
	}
	typeTarget, err := EncodeNameTarget(NameTarget{Kind: KindType, ID: typeID})
	if err != nil {
		t.Fatal(err)
	}
	kv := map[string][]byte{
		string(DescriptorKey(PublicID)):          nsDesc,
		string(NameKey(NoNamespace, PublicName)): nsTarget,
		string(DescriptorKey(typeID)):            typeDesc,
		string(NameKey(PublicID, "org_id")):      typeTarget,
	}
	var keys []string
	for k := range kv {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	calls := 0
	var scan Scan = func(lower, upper []byte, fn func(key, value []byte) error) error {
		calls++
		for _, k := range keys {
			if k >= string(lower) && (upper == nil || k < string(upper)) {
				if err := fn([]byte(k), kv[k]); err != nil {
					return err
				}
			}
		}
		return nil
	}

	vs := NewVersions()
	v := vs.Take(4)
	defer vs.Release(v)

	got1, err := v.TenantTypeNames(scan)
	if err != nil {
		t.Fatalf("first TenantTypeNames: %v", err)
	}
	if calls == 0 {
		t.Fatal("first TenantTypeNames did not scan")
	}
	afterFirst := calls
	if got := got1[ids.TenantTypeID(typeID)].String(); got != "public.org_id" {
		t.Fatalf("first TenantTypeNames[%d] = %q, want public.org_id", typeID, got)
	}

	got2, err := v.TenantTypeNames(scan)
	if err != nil {
		t.Fatalf("second TenantTypeNames: %v", err)
	}
	if calls != afterFirst {
		t.Fatalf("second TenantTypeNames scanned %d times, want 0", calls-afterFirst)
	}
	if got := got2[ids.TenantTypeID(typeID)].String(); got != "public.org_id" {
		t.Fatalf("second TenantTypeNames[%d] = %q, want public.org_id", typeID, got)
	}
}
