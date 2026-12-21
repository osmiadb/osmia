package queryprocessor

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// wroteCatalog is the bindSource of a transaction that wrote the catalog.
type wroteCatalog struct{ *txn.Tx }

func (wroteCatalog) WroteCatalog() bool { return true }

// A statement of a transaction that wrote the catalog, a statement longer
// than plancache.MaxText bytes, and DDL bind at each run and stay out of the
// cache.
func TestTheCacheKeepsNoPlanOfACatalogThatTheTransactionWroteNorOfALongStatement(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	long := "SELECT id FROM t /*" + strings.Repeat(" ", plancache.MaxText) + "*/"
	for _, c := range []struct {
		name string
		sql  string
		tx   func(*txn.Tx) bindSource
	}{
		{"a transaction that wrote the catalog", "SELECT id FROM t", func(tx *txn.Tx) bindSource { return wroteCatalog{tx} }},
		{"a long statement", long, func(tx *txn.Tx) bindSource { return tx }},
		{"DDL", "CREATE TABLE u (id INT64, PRIMARY KEY (id))", func(tx *txn.Tx) bindSource { return tx }},
	} {
		plans := &plancache.Cache{}
		parsed, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		for range 2 {
			tx := c.tx(begin(t, l))
			cp, err := plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if cp.Cached {
				t.Errorf("%s unexpectedly cached", c.name)
			}
		}
	}
}

// A statement that the cache keeps binds with no reads of the transaction:
// a hit binds nothing, so a miss that read the catalog through the
// transaction would read other keys than the hit. DDL binds with them.
func TestAStatementThatTheCacheKeepsBindsWithNoReads(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	for _, c := range []struct {
		sql   string
		reads bool
	}{
		{"SELECT id FROM t", false},
		{"INSERT INTO t (id) VALUES (1)", false},
		{"CREATE TABLE u (id INT64, PRIMARY KEY (id))", true},
	} {
		parsed, err := syntax.Parse(c.sql)
		if err != nil {
			t.Fatal(err)
		}
		tx := begin(t, l)
		plans := &plancache.Cache{}
		if _, err := plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil); err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := len(tx.Reads()) > 0; got != c.reads {
			t.Errorf("%s recorded transaction reads %t (%+v), want %t", c.sql, got, tx.Reads(), c.reads)
		}
	}
}
