package catalog

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// scanOf returns a Scan of the keys of kv, each with its value.
func scanOf(kv map[string][]byte) Scan {
	return func(lower, upper []byte, fn func(key, value []byte) error) error {
		var keys []string
		for k := range kv {
			if k >= string(lower) && (upper == nil || k < string(upper)) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			if err := fn([]byte(k), kv[k]); err != nil {
				return err
			}
		}
		return nil
	}
}

// nameTarget returns the value of a name key of the object t.
func nameTarget(t *testing.T, target NameTarget) []byte {
	t.Helper()
	v, err := EncodeNameTarget(target)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// Names lists the names of one namespace in the byte order of the names,
// with their objects, and no name of another namespace, also of the
// namespaces with the IDs next to it. The names of the namespaces are the
// names in NoNamespace. An error of fn stops the list, and a name key whose
// value does not decode fails it.
func TestNamesListsTheNamesOfOneNamespace(t *testing.T) {
	kv := map[string][]byte{
		string(NameKey(NoNamespace, PublicName)): nameTarget(t, NameTarget{Kind: KindNamespace, ID: PublicID}),
		string(NameKey(NoNamespace, "billing")):  nameTarget(t, NameTarget{Kind: KindNamespace, ID: 7}),
		string(NameKey(PublicID, "zeta")):        nameTarget(t, NameTarget{Kind: KindTable, ID: 3}),
		string(NameKey(PublicID, "alpha")):       nameTarget(t, NameTarget{Kind: KindTable, ID: 4}),
		string(NameKey(PublicID, "alpha_2")):     nameTarget(t, NameTarget{Kind: KindTable, ID: 5}),
		string(NameKey(2, "other")):              nameTarget(t, NameTarget{Kind: KindTable, ID: 6}),
		string(NameKey(7, "invoices")):           nameTarget(t, NameTarget{Kind: KindTable, ID: 8}),
		string(DescriptorKey(3)):                 {1},
		string(IDCounterKey()):                   {2},
	}
	list := func(ns ObjectID) []string {
		t.Helper()
		var got []string
		err := scanOf(kv).Names(ns, func(name string, target NameTarget) error {
			got = append(got, fmt.Sprintf("%s=%s/%d", name, target.Kind, target.ID))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got, want := list(NoNamespace), []string{"billing=namespace/7", "public=namespace/1"}; !slices.Equal(got, want) {
		t.Errorf("the names of the namespaces are %q, want %q", got, want)
	}
	if got, want := list(PublicID), []string{"alpha=table/4", "alpha_2=table/5", "zeta=table/3"}; !slices.Equal(got, want) {
		t.Errorf("the names in public are %q, want %q", got, want)
	}
	if got := list(9); len(got) != 0 {
		t.Errorf("the names in a namespace with no name are %q, want none", got)
	}

	stop := errors.New("stop")
	n := 0
	err := scanOf(kv).Names(PublicID, func(string, NameTarget) error { n++; return stop })
	if !errors.Is(err, stop) || n != 1 {
		t.Errorf("Names with an fn that fails = %v after %d calls, want the error of fn after 1 call", err, n)
	}
	kv[string(NameKey(PublicID, "broken"))] = []byte{0xff}
	if err := scanOf(kv).Names(PublicID, func(string, NameTarget) error { return nil }); err == nil {
		t.Error("Names over a name key whose value does not decode succeeded")
	}
}

func TestScanSharedTablesAndTenantTypes(t *testing.T) {
	shared := accounts(t, 10)
	shared.Shared = true
	regular := accounts(t, 11)
	tenantType := &NominalType{ID: 12, Base: types.Of(types.String), IsTenant: true}
	plainType := &NominalType{ID: 13, Base: types.Of(types.Int64)}
	encode := func(d Descriptor) []byte {
		t.Helper()
		v, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	kv := map[string][]byte{
		string(DescriptorKey(PublicID)): encode(&Namespace{ID: PublicID}),
		string(DescriptorKey(10)):       encode(shared),
		string(DescriptorKey(11)):       encode(regular),
		string(DescriptorKey(12)):       encode(tenantType),
		string(DescriptorKey(13)):       encode(plainType),
		string(DescriptorKey(14)):       encode(NewStream(14)),
		string(DescriptorKey(15)):       encode(newQueue(15)),
		string(DescriptorKey(16)):       encode(newConsumer(16)),
		string(DescriptorKey(17)):       encode(newSchedule(17)),
	}
	has, err := scanOf(kv).HasSharedTables()
	if err != nil || !has {
		t.Fatalf("HasSharedTables = (%v, %v), want (true, nil)", has, err)
	}
	var gotShared []ObjectID
	if err := scanOf(kv).SharedTables(func(id ObjectID) error {
		gotShared = append(gotShared, id)
		return nil
	}); err != nil || !slices.Equal(gotShared, []ObjectID{10}) {
		t.Fatalf("SharedTables = (%v, %v), want ([10], nil)", gotShared, err)
	}
	gotTenants, err := scanOf(kv).TenantTypeIDs()
	if err != nil || !slices.Equal(gotTenants, []ObjectID{12}) {
		t.Fatalf("TenantTypeIDs = (%v, %v), want ([12], nil)", gotTenants, err)
	}
	delete(kv, string(DescriptorKey(10)))
	if has, err := scanOf(kv).HasSharedTables(); err != nil || has {
		t.Fatalf("HasSharedTables without shared table = (%v, %v), want (false, nil)", has, err)
	}

	if shared, err := IsSharedTableDescriptor([]byte{}); err != nil || shared {
		t.Errorf("IsSharedTableDescriptor on empty bytes = (%v, %v), want (false, nil)", shared, err)
	}
	if tenant, err := IsTenantTypeDescriptor([]byte{}); err != nil || tenant {
		t.Errorf("IsTenantTypeDescriptor on empty bytes = (%v, %v), want (false, nil)", tenant, err)
	}

	// Valid wire bytes with no known kind are ignored by the scan helpers.
	kv[string(DescriptorKey(98))] = appendMsgField(nil, 1000, []byte("future"))
	if has, err := scanOf(kv).HasSharedTables(); err != nil || has {
		t.Errorf("HasSharedTables over unknown-field descriptor = (%v, %v), want (false, nil)", has, err)
	}
	gotShared = nil
	if err := scanOf(kv).SharedTables(func(id ObjectID) error {
		gotShared = append(gotShared, id)
		return nil
	}); err != nil || len(gotShared) != 0 {
		t.Errorf("SharedTables over unknown-field descriptor = (%v, %v), want (empty, nil)", gotShared, err)
	}
	if gotTenants, err := scanOf(kv).TenantTypeIDs(); err != nil || !slices.Equal(gotTenants, []ObjectID{12}) {
		t.Errorf("TenantTypeIDs over unknown-field descriptor = (%v, %v), want ([12], nil)", gotTenants, err)
	}

	kv[string(DescriptorKey(99))] = []byte{0xff}
	if _, err := scanOf(kv).HasSharedTables(); err == nil {
		t.Error("HasSharedTables over corrupt descriptor succeeded, want error")
	}
	if err := scanOf(kv).SharedTables(func(ObjectID) error { return nil }); err == nil {
		t.Error("SharedTables over corrupt descriptor succeeded, want error")
	}
	if _, err := scanOf(kv).TenantTypeIDs(); err == nil {
		t.Error("TenantTypeIDs over corrupt descriptor succeeded, want error")
	}
}
