package catalog

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// openMachineOn returns a State Machine in the directory "state" on fsys,
// on an executor of backgroundtest. It closes the Machine at the end of the
// test, unless the test closed it.
func openMachineOn(t *testing.T, fsys vfs.FS) *statemachine.Machine {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(fsys, "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	return m
}

// get returns the value at key in the Table / State layer of m.
func get(t *testing.T, m *statemachine.Machine, key []byte) []byte {
	t.Helper()
	tables, _ := m.Layers()
	value, found, err := tables.Get(key)
	if err != nil || !found {
		t.Fatalf("Get(%x) = %v, %v", key, found, err)
	}
	return value
}

// checkCatalog checks that the catalog of m has the namespace public, at its
// name, and the counter of the object IDs, and the table tbl at its name in
// public.
func checkCatalog(t *testing.T, m *statemachine.Machine, tbl *Table) {
	t.Helper()
	for _, c := range []struct {
		name   string
		key    []byte
		object NameTarget
	}{
		{PublicName, NameKey(NoNamespace, PublicName), NameTarget{KindNamespace, PublicID}},
		{"accounts", NameKey(PublicID, "accounts"), tbl.Object()},
	} {
		if got, err := DecodeNameTarget(get(t, m, c.key)); err != nil || got != c.object {
			t.Errorf("the name %s is the object %v, %v, want %v", c.name, got, err, c.object)
		}
	}
	for _, want := range []Descriptor{&Namespace{ID: PublicID}, tbl} {
		id := want.Object().ID
		if got, err := DecodeDescriptor(id, get(t, m, DescriptorKey(id))); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("the descriptor of the object %d is %+v, %v, want %+v", id, got, err, want)
		}
	}
	if got, err := DecodeIDCounter(get(t, m, IDCounterKey())); err != nil || got != tbl.ID {
		t.Errorf("the counter of the object IDs is %d, %v, want %d", got, err, tbl.ID)
	}
}

func TestTheCatalogStartsWithTheNamespacePublicAndIsInTheCheckpoint(t *testing.T) {
	fsys := vfs.NewMem()
	m := openMachineOn(t, fsys)
	tables, _ := m.Layers()
	if _, found, err := tables.Get(IDCounterKey()); err != nil || found {
		t.Fatalf("a new Table / State layer has the id_counter key: %v, %v", found, err)
	}
	bootstrap, err := Bootstrap()
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	// The entry after the bootstrap creates a table with the next object ID.
	tbl := accounts(t, PublicID+1)
	descriptor, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	name, err := EncodeNameTarget(tbl.Object())
	if err != nil {
		t.Fatalf("EncodeNameTarget: %v", err)
	}
	counter, err := EncodeIDCounter(tbl.ID)
	if err != nil {
		t.Fatalf("EncodeIDCounter: %v", err)
	}
	at := ids.StampOf(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	for i, mutations := range [][]logentry.Mutation{bootstrap, {
		logentry.TablePut{Key: DescriptorKey(tbl.ID), Value: descriptor},
		logentry.TablePut{Key: NameKey(PublicID, "accounts"), Value: name},
		logentry.TablePut{Key: IDCounterKey(), Value: counter},
	}} {
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: at.Add(ids.DurationMicros(i)), Mutations: mutations})
		if err != nil {
			t.Fatalf("EncodeEntry: %v", err)
		}
		if err := m.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatalf("Apply: %v", err)
		}
	}
	checkCatalog(t, m, tbl)

	// Close makes a checkpoint, and a Machine that opens starts from it.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	checkCatalog(t, openMachineOn(t, fsys), tbl)
}
