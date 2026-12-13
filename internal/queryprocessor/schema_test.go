package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// The entry of DROP SCHEMA CASCADE deletes the ranges of every key of each
// table in the namespace, and no key of a row one by one. It also deletes
// the names and the definitions of the tables and of the namespace. After
// the State Machine applied the entry, the state has no key of them.
func TestTheEntryOfADropOfANamespaceDeletesTheRangesOfItsTables(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE SCHEMA s"),
		step("CREATE TABLE s.a (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE s.b (id INT64, PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO s.a (id) VALUES (1), (2), (3)"),
		step("INSERT INTO s.b (id) VALUES (1), (2), (3)"),
	)
	state := lastState(t, e)
	ns := nameIn(t, state, catalog.NoNamespace, "s")
	tables := []catalog.ObjectID{nameIn(t, state, ns, "a"), nameIn(t, state, ns, "b")}
	batch(t, l, step("DROP SCHEMA s CASCADE"))

	ranges, deletes := 0, 0
	for _, m := range lastEntry(t, e).Mutations {
		switch m.(type) {
		case logentry.TableDeleteRange:
			ranges++
		case logentry.TableDelete:
			deletes++
		default:
			t.Errorf("the entry of DROP SCHEMA has the mutation %v, want only deletes", m)
		}
	}
	if want := len(tables) * len(catalog.TableSpans(1)); ranges != want || deletes != 2*len(tables)+2 {
		t.Errorf("the entry of DROP SCHEMA has %d range deletes and %d deletes, want %d and %d", ranges, deletes, want, 2*len(tables)+2)
	}
	state = lastState(t, e)
	keys := [][]byte{catalog.NameKey(catalog.NoNamespace, "s"), catalog.DescriptorKey(ns)}
	for i, id := range tables {
		for _, s := range catalog.TableSpans(id) {
			if got := keysIn(t, state, s.Start, s.End); len(got) != 0 {
				t.Errorf("the range [%x, %x) of the dropped table %d has the keys %x after the drop", s.Start, s.End, id, got)
			}
		}
		keys = append(keys, catalog.NameKey(ns, []string{"a", "b"}[i]), catalog.DescriptorKey(id))
	}
	for _, key := range keys {
		if _, found, err := state.Get(key); err != nil || found {
			t.Errorf("the key %x of the dropped namespace: found %v, error %v; want no key", key, found, err)
		}
	}
}

// nameIn returns the object ID of the name name in the namespace ns of
// state.
func nameIn(t *testing.T, state kv.Reader, ns catalog.ObjectID, name string) catalog.ObjectID {
	t.Helper()
	target, found, err := catalog.Get(state.Get).Name(ns, name)
	if err != nil || !found {
		t.Fatalf("the name %s in the namespace %d: found %v, error %v", name, ns, found, err)
	}
	return target.ID
}
