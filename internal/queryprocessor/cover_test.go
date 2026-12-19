package queryprocessor

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A read that gives the columns that it reads from the keys of an index or of
// a unique constraint conflicts with a commit that changes one of those
// values, or that writes into the ranges of the read, and not with a commit
// that changes another column of a row that it read. A value that the 0x01
// entry of an index gives is a read of that entry: a row of the read can
// change it to a value out of every range of the read.
func TestACoveringReadConflictsWithAChangeOfAValueThatItRead(t *testing.T) {
	const (
		byAOrB   = "SELECT a FROM e WHERE a = 1 OR b = 1"
		countByA = "SELECT count(*) FROM e WHERE a = 1"
		byEmail  = "SELECT id FROM u WHERE email = 'a@x'"
	)
	for _, c := range []struct {
		name     string
		a, b     string
		conflict bool
	}{
		{"a value of a 0x01 entry that moves out of every range", byAOrB, "UPDATE e SET a = 6 WHERE id = 2", true},
		{"another column of a row whose value a 0x01 entry gave", byAOrB, "UPDATE e SET v = 1 WHERE id = 2", false},
		{"a row that leaves a count", countByA, "UPDATE e SET a = 2 WHERE id = 1", true},
		{"a row that comes into a count", countByA, "INSERT INTO e (id, a, b, v) VALUES (3, 1, 0, 0)", true},
		{"another column of a row of a count", countByA, "UPDATE e SET v = 1 WHERE id = 1", false},
		{"the value of an entry of a unique constraint", byEmail, "UPDATE u SET email = 'c@x' WHERE id = 1", true},
		{"another column of the row of an entry", byEmail, "UPDATE u SET name = 'z' WHERE id = 1", false},
		{"a column that no entry holds", "SELECT name FROM u WHERE email = 'a@x'", "UPDATE u SET name = 'z' WHERE id = 1", true},
		{"a delete of a row of a read in the order of an index", "SELECT a FROM e ORDER BY a", "DELETE FROM e WHERE id = 2", true},
		{"another column of a row of a read in the order of an index", "SELECT a FROM e ORDER BY a", "UPDATE e SET v = 1 WHERE id = 2", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, l,
				step("CREATE TABLE e (id INT64, a INT64, b INT64, v INT64, PRIMARY KEY (id), INDEX (a), INDEX (b))"),
				step("CREATE TABLE u (id INT64, email STRING, name STRING, PRIMARY KEY (id), CONSTRAINT u_email UNIQUE (email))"),
				step("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
			)
			batch(t, l,
				step("INSERT INTO e (id, a, b, v) VALUES (1, 1, 9, 0), (2, 5, 1, 0)"),
				step("INSERT INTO u (id, email, name) VALUES (1, 'a@x', 'n'), (2, 'b@x', 'n')"),
			)
			a := begin(t, l)
			runIn(t, a, step(c.a), step("INSERT INTO log (id) VALUES (1)"))
			batch(t, l, step(c.b))
			err := l.commit(t.Context(), a, l.adj.Commit)
			switch {
			case c.conflict && !errors.Is(err, errConflict):
				t.Errorf("the commit of A (%s) after B (%s) = %v, want a conflict", c.a, c.b, err)
			case !c.conflict && err != nil:
				t.Errorf("the commit of A (%s) after B (%s) = %v, want nil", c.a, c.b, err)
			}
		})
	}
}

// A read by a unique constraint whose entries hold the columns that it reads
// records the range of its entries alone, and returns the rows of a read of
// whole rows.
func TestAReadByAUniqueConstraintThatReadsItsColumnsRecordsItsEntriesAlone(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE u (id INT64, email Nullable(STRING), name STRING, PRIMARY KEY (id), CONSTRAINT u_email UNIQUE (email))"),
	)
	batch(t, l, step("INSERT INTO u (id, email, name) VALUES (1, 'a@x', 'n'), (2, NULL, 'm'), (3, 'c@x', 'o')"))
	tab := tableOf(t, l, "u")
	tx := begin(t, l)
	res := runIn(t, tx, step("SELECT id, email FROM u WHERE email >= 'a@x' ORDER BY email"))
	if want := [][]types.Value{row(i64(1), str("a@x")), row(i64(3), str("c@x"))}; !reflect.DeepEqual(res[0].Rows, want) {
		t.Errorf("the rows by the unique constraint = %v, want %v", res[0].Rows, want)
	}
	start, err := tablekey.UniqueEntryValuesSpan(tab.ID, tab.Uniques[0].ID, keyspace.NoTenant(), []tablekey.EntryValue{tablekey.EntryOf(tablekey.String("a@x"), false)})
	if err != nil {
		t.Fatal(err)
	}
	got := tx.Reads()
	if len(got) != 1 || got[0].Kind != keys.UniqueEntry || got[0].Object != uint64(tab.ID) || !bytes.Equal(got[0].Lower, start.Start) {
		t.Errorf("the reads of the read by the unique constraint = %+v, want the range of its entries from %x", got, start.Start)
	}
}

// A transaction whose tenant ID is no value of the tenant column of a table,
// such as "007" for an INT64 column, reads no row of the table by an index or
// by a unique constraint, also when it reads the tenant column alone.
func TestACoveringReadOfATenantIDThatNoValueHasReadsNoRow(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TENANT TYPE IF NOT EXISTS tk_int64 AS INT64"), step("CREATE TABLE n (tn tk_int64, id INT64, s STRING, e STRING, PRIMARY KEY (id), INDEX (s), UNIQUE (e)) TENANT KEY (tn)"))
	seven, err := l.ResolveTenant(t.Context(), "tk_int64", "7", dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), seven, []Step{step("INSERT INTO n (id, s, e) VALUES (1, 'a', 'x')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	padded, err := tenant.Parse(seven.TypeID(), "007", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	for ten, want := range map[tenant.Key]int{seven: 1, padded: 0} {
		for _, sql := range []string{"SELECT tn FROM n WHERE s = 'a'", "SELECT tn FROM n ORDER BY s", "SELECT tn FROM n WHERE e = 'x'"} {
			res, err := executeTx(l, t.Context(), ten, []Step{step(sql)}, nil, nil)
			if err != nil || len(res[0].Rows) != want {
				t.Errorf("%s in the tenant %v = %v, %v; want %d rows", sql, ten, res, err, want)
			}
		}
	}
}

// A read by the index of a LINK column gives the values of the LINK
// column, and of the primary key, from the keys of the index, without the
// rows: it reads no key of a row, and returns the values of a read that
// returns whole rows.
func TestAReadByTheIndexOfALinkGivesItsValuesWithoutTheRows(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE customers (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE orders (id INT64, customer_id INT64, total INT64, PRIMARY KEY (id), LINK customer (customer_id) TO customers, INDEX (customer_id))"),
	)
	batch(t, l,
		step("INSERT INTO customers (id) VALUES (1), (2), (3)"),
		step("INSERT INTO orders (id, customer_id, total) VALUES (10, 1, 5), (11, 2, 6), (12, 1, 7), (13, 3, 8), (14, 2, 9)"),
	)
	tab := tableOf(t, l, "orders")
	for _, c := range []struct{ covered, whole string }{
		{"SELECT customer_id FROM orders WHERE customer_id = 1", "SELECT customer_id, total FROM orders WHERE customer_id = 1"},
		{"SELECT id, customer_id FROM orders WHERE customer_id IN (1, 3)", "SELECT id, customer_id, total FROM orders WHERE customer_id IN (1, 3)"},
		{"SELECT count(*) FROM orders WHERE customer_id IN (2, 3)", "SELECT count(*), max(total) FROM orders WHERE customer_id IN (2, 3)"},
	} {
		tx := begin(t, l)
		covered := runIn(t, tx, step(c.covered))[0].Rows
		for _, r := range tx.Reads() {
			if r.Kind == keys.TableRow && r.Object == uint64(tab.ID) {
				t.Errorf("%s reads the row %x", c.covered, r.Lower)
			}
		}
		whole := query(t, l, c.whole).Rows
		if len(covered) == 0 || len(covered) != len(whole) {
			t.Fatalf("%s = %v, and %s = %v; want the same number of rows, and one or more", c.covered, covered, c.whole, whole)
		}
		for i := range covered {
			if !reflect.DeepEqual(covered[i], whole[i][:len(covered[i])]) {
				t.Errorf("the row %d of %s = %v, want %v", i, c.covered, covered[i], whole[i][:len(covered[i])])
			}
		}
	}
}
