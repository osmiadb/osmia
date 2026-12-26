package txn

import (
	"cmp"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

type deleteHookEntry struct {
	id    ids.DeleteHookID
	stage catalog.SchemaStage
}

// deletedTable records the earliest statement step that deleted a row of a
// table together with the table's sorted (hook ID, stage) set at that time.
type deletedTable struct {
	step  int
	hooks []deleteHookEntry
}

func deleteHookSetOf(hooks []catalog.OnDeleteEmit) []deleteHookEntry {
	if len(hooks) == 0 {
		return nil
	}
	out := make([]deleteHookEntry, len(hooks))
	for i, h := range hooks {
		out[i] = deleteHookEntry{id: h.ID, stage: h.Stage}
	}
	slices.SortFunc(out, func(a, b deleteHookEntry) int {
		return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.stage, b.stage))
	})
	return out
}

// recordDeletedTable records the first delete step and snapshot delete hook
// set for def. Subsequent deletes of the same table preserve the earliest
// step. Savepoint.Rollback restores prior state.
func recordDeletedTable(t *Tx, def *catalog.Table) {
	if def == nil {
		return
	}
	if _, exists := t.schema.deletedTables[def.ID]; exists {
		return
	}
	t.sp.beforeDeletedTable(&t.schema, def.ID)
	if t.schema.deletedTables == nil {
		t.schema.deletedTables = map[catalog.ObjectID]deletedTable{}
	}
	t.schema.deletedTables[def.ID] = deletedTable{
		step:  t.step,
		hooks: deleteHookSetOf(def.OnDeleteEmits),
	}
}

// changedDeleteHooks returns a conflict for the earliest table from which t
// deleted at least one row whose delete hook set (hook IDs and stages) in c
// differs from the set recorded at delete time. Dropped tables are skipped so
// preconditions report OBJECT_NOT_FOUND.
func changedDeleteHooks(t *Tx, c catalog.Reader) (Conflicted, bool, error) {
	if len(t.schema.deletedTables) == 0 {
		return Conflicted{}, false, nil
	}
	idsSorted := slices.SortedFunc(maps.Keys(t.schema.deletedTables), func(a, b catalog.ObjectID) int {
		da, db := t.schema.deletedTables[a], t.schema.deletedTables[b]
		return cmp.Or(cmp.Compare(da.step, db.step), cmp.Compare(a, b))
	})
	for _, id := range idsSorted {
		d, found, err := c.Descriptor(id)
		if err != nil {
			return Conflicted{}, false, err
		}
		def, ok := d.(*catalog.Table)
		if !found || !ok {
			continue
		}
		dt := t.schema.deletedTables[id]
		if !slices.Equal(dt.hooks, deleteHookSetOf(def.OnDeleteEmits)) {
			return t.definitionRead(id, dt.step), true, nil
		}
	}
	return Conflicted{}, false, nil
}
