package node

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// openLead opens a node on a new directory, and returns it with its
// Processor, which leads.
func openLead(t *testing.T) (*Node, *queryprocessor.Processor) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(Options{FS: vfs.OS{}, Dir: filepath.Join(t.TempDir(), "data"), Clock: clock.Real{}, Stop: h.Stop})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	return n, lead
}

// runSQL runs the statements sql in one batch through lead.
func runSQL(t *testing.T, lead *queryprocessor.Processor, sql ...string) error {
	t.Helper()
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	_, err := lead.ExecuteTx(t.Context(), tenant.ID{}, steps, nil, nil)
	return err
}

// reasonOf returns the reason of err, or the empty reason.
func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

// A link that a CREATE TABLE adds to the definition of its target is a rule
// on the rows of the target. The sync of the definition to a Data Shard is
// no conflict of the transactions that used the target, so the commit of a
// transaction that removed a row of the target before the link existed
// conflicts on the definition of the target, and its next run meets the
// row that points to the row. Without the conflict, the commit would leave
// the row of the link pointing to no row.
func TestANewLinkMakesTheCommitOfARemovalOfItsTargetConflict(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	err := lead.Transaction(t.Context(), queryprocessor.Begin{}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "DELETE FROM a WHERE id = 1"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "CREATE TABLE b (id INT64, a REF(a), PRIMARY KEY (id))"); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "INSERT INTO b (id, a) VALUES (1, 1)"); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if got := reasonOf(err); got != reasons.TxConflict {
		t.Fatalf("the commit of the delete after the link = %v, want TX_CONFLICT", err)
	}
	if got := reasonOf(runSQL(t, lead, "DELETE FROM a WHERE id = 1")); got != reasons.DependentsExist {
		t.Errorf("the next run of the delete = %v, want DEPENDENTS_EXIST", got)
	}
}

// A change of the definition of a table that adds no rule on the rows, such
// as the removal of a link that pointed to it, is no conflict: the commit of
// a transaction that wrote rows of the table with the definition before
// builds its writes again with the new definition, and commits.
func TestAChangeOfADefinitionWithNoNewRuleDoesNotConflict(t *testing.T) {
	_, lead := openLead(t)
	if err := runSQL(t, lead, "CREATE TABLE a (id INT64, PRIMARY KEY (id))", "CREATE TABLE b (id INT64, a REF(a), PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	err := lead.Transaction(t.Context(), queryprocessor.Begin{}, func(it *queryprocessor.Interactive) (queryprocessor.End, error) {
		if _, err := it.Execute(queryprocessor.Step{SQL: "INSERT INTO a (id) VALUES (2)"}); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "DROP TABLE b"); err != nil {
			return queryprocessor.Rollback, err
		}
		if err := runSQL(t, lead, "INSERT INTO a (id) VALUES (3)"); err != nil {
			return queryprocessor.Rollback, err
		}
		return queryprocessor.Commit, nil
	})
	if err != nil {
		t.Fatalf("the commit of the insert after the drop of the link: %v", err)
	}
	res, err := lead.ExecuteTx(t.Context(), tenant.ID{}, []queryprocessor.Step{{SQL: "SELECT id FROM a ORDER BY id"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, row := range res[0].Rows {
		ids = append(ids, row[0].AsInt64())
	}
	if !slices.Equal(ids, []int64{1, 2, 3}) {
		t.Errorf("the rows of a are %v, want [1 2 3]", ids)
	}
}

// A Data Shard that catches up by the difference of two catalogs deletes
// the keys that a change of a definition of a table took away, as the
// entries of the DDL delete them: the same spans as access.DroppedSpans.
// The put of the definition of a table is no write of the entry of the
// sync, and the put of another definition is.
func TestTheSyncOfAChangedTableDeletesWhatTheChangeTookAway(t *testing.T) {
	old := catalog.NewTable(9)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "name", Type: types.Of(types.String)}} {
		if _, err := old.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := old.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := old.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	def := old.Clone()
	def.Indexes = nil
	encode := func(d catalog.Descriptor) []byte {
		v, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	got, err := changedTableSpans(catalog.DescriptorKey(9), encode(old), encode(def))
	if err != nil {
		t.Fatal(err)
	}
	spans, err := access.DroppedSpans(old, def)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(spans) || len(spans) != 3 {
		t.Fatalf("the sync deletes %v, want the %d spans %v", got, len(spans), spans)
	}
	for i, m := range got {
		r := m.(logentry.TableDeleteRange)
		if !bytes.Equal(r.Lower, spans[i].Start) || !bytes.Equal(r.Upper, spans[i].End) {
			t.Errorf("the range %d is [%x, %x), want [%x, %x)", i, r.Lower, r.Upper, spans[i].Start, spans[i].End)
		}
	}
	if more, err := changedTableSpans(catalog.NameKey(catalog.PublicID, "t"), []byte{1}, []byte{2}); err != nil || more != nil {
		t.Errorf("the sync of a name deletes %v, %v, want nothing", more, err)
	}
	for _, c := range []struct {
		name  string
		put   logentry.TablePut
		table bool
	}{
		{"the definition of a table", logentry.TablePut{Key: catalog.DescriptorKey(9), Value: encode(def)}, true},
		{"the definition of a namespace", logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: encode(&catalog.Namespace{ID: catalog.PublicID})}, false},
		{"a name", logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "t"), Value: []byte{1}}, false},
	} {
		if got, err := isTableDefinition(c.put); err != nil || got != c.table {
			t.Errorf("%s: isTableDefinition = %v, %v, want %v", c.name, got, err, c.table)
		}
	}
}
