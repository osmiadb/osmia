package queryprocessor

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// cacheCase is a statement that the tests of the cache of plans run in the
// transactions of several tenants: its step, whether it runs in a read-only
// transaction, and the size of its pages, or 0.
type cacheCase struct {
	step     Step
	readOnly bool
	pageSize uint32
}

// cacheCases are the statements of each family that the cache keeps,
// over the objects that setUpCacheObjects creates.
func cacheCases() []cacheCase {
	s := func(sql string, params ...types.Value) cacheCase { return cacheCase{step: step(sql, params...)} }
	ro := func(sql string) cacheCase { return cacheCase{step: step(sql), readOnly: true} }
	receipt := types.StringValue("no receipt")
	omitted := Step{SQL: "SELECT id FROM items WHERE OPTIONAL (v = $p1) ORDER BY id", Params: ParamMap{"p1": {State: bind.ParamOmitted}}}
	return []cacheCase{
		s("SELECT id, v FROM items ORDER BY id"),
		s("SELECT id FROM items WHERE v > $p1 ORDER BY id", types.Int64Value(0)),
		s("EXPLAIN SELECT id FROM items WHERE id = 1"),
		{step: step("SELECT id, v FROM items ORDER BY id"), pageSize: 1},
		s("SELECT c.id, c.org.name FROM custs AS c ORDER BY c.id"),
		s("SELECT id FROM items WHERE OPTIONAL (v = $p1) ORDER BY id", types.Int64Value(10)),
		{step: omitted},
		s("SELECT id FROM items WHERE id = $p1"),
		s("INSERT INTO items (id, v) VALUES (100, 1)"),
		s("INSERT INTO items (tn, id, v) VALUES ('a', 101, 1)"),
		s("INSERT INTO nums (id) VALUES (5)"),
		s("UPDATE items SET v = v + 1 WHERE id = 1"),
		s("DELETE FROM items WHERE id = 2"),
		s("EXPLAIN UPDATE items SET v = 0 WHERE id = 1"),
		s("TRUNCATE QUEUE q"),
		s("EMIT INTO ev (n) VALUES (7)"),
		s("EMIT INTO ev (tn, n) VALUES ('a', 8)"),
		s("EMIT ASYNC INTO q (tn, n) VALUES ('b', 9)"),
		s("CANCEL ON ev NAMED 'no event'"),
		s("ACK ON w $p1", receipt),
		s("NAK ON w $p1", receipt),
		s("DEFER ON w $p1 DELAY INTERVAL '5 seconds'", receipt),
		s("TERM ON w $p1", receipt),
		s("REDRIVE FROM dead_letters(w) WHERE n = 1 LIMIT 1"),
		s("INSERT INTO dead_letters(w) (n) VALUES (3) RETURNING tn, n"),
		s("DELETE FROM dead_letters(w) WHERE n = 3"),
		s("TRUNCATE STREAM ev"),
		ro("SELECT * FROM unsettled_events(w)"),
		ro("SELECT * FROM dead_letters(w)"),
		ro("SELECT tn, n FROM scheduled_events(ev)"),
	}
}

// setUpCacheObjects creates the objects of cacheCases in l, with rows of
// the tenants a and b, and returns the tenants a and b of tk_string, and the
// tenant 7 of tk_int64 with a key of the tenant ID "x" of that type, which
// no value of its tenant columns has.
func setUpCacheObjects(t *testing.T, l *Processor) (a, b, seven, bad tenant.Key) {
	t.Helper()
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TENANT TYPE tk_int64 AS INT64"),
		step("CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE TABLE orgs (tn tk_string, id INT64, name STRING, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE TABLE custs (tn tk_string, id INT64, org_id INT64, PRIMARY KEY (tn, id), LINK org (tn, org_id) TO orgs) TENANT KEY (tn)"),
		step("CREATE TABLE nums (tn tk_int64, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE STREAM ev (tn tk_string, n INT64) TENANT KEY (tn)"),
		step("CREATE CONSUMER w ON ev"),
		step("CREATE QUEUE q (tn tk_string, n INT64) TENANT KEY (tn)"),
	)
	var err error
	if a, err = tkString(l, "a"); err != nil {
		t.Fatal(err)
	}
	if b, err = tkString(l, "b"); err != nil {
		t.Fatal(err)
	}
	if seven, err = l.ResolveTenant(t.Context(), "tk_int64", "7", dberr.Sprintf("the tenant of the test")); err != nil {
		t.Fatal(err)
	}
	if bad, err = tenant.Of(seven.TypeID(), types.StringValue("x"), "the tenant of the test"); err != nil {
		t.Fatal(err)
	}
	for i, tn := range []tenant.Key{a, b} {
		n := int64(10 * (i + 1))
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{
			step("INSERT INTO items (id, v) VALUES (1, $p1), (2, $p2), (3, $p3)", types.Int64Value(n), types.Int64Value(n+1), types.Int64Value(n+2)),
			step("INSERT INTO orgs (id, name) VALUES (1, $p1)", types.StringValue(fmt.Sprintf("org of %d", n))),
			step("INSERT INTO custs (id, org_id) VALUES (1, 1), (2, 1)"),
			step("EMIT INTO ev (n) VALUES ($p1) VISIBLE AFTER INTERVAL '1 hour'", types.Int64Value(n)),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	return a, b, seven, bad
}

// cacheRun is what a run of a statement gives that a client or the commit
// sees: the result, the error, the reads of the transaction, and the
// request of its commit. The tests compare the run of a statement whose
// plan comes from the cache with a run that binds it.
type cacheRun struct {
	result, err, reads, commit string
}

// runCached runs c in a new transaction of the tenant tn on the last
// committed state of l, with the plans of plans.
func runCached(t *testing.T, l *Processor, plans *plancache.Cache, tn tenant.Key, c cacheCase) cacheRun {
	t.Helper()
	tx := beginIn(t, l, tn)
	if c.readOnly {
		tx.ReadOnly()
	}
	parsed, err := parse(c.step.SQL, statements.RpcExecuteTx, tn, c.step.Params, c.pageSize > 0)
	if err != nil {
		t.Fatalf("parse %q: %v", c.step.SQL, err)
	}
	page, err := buildPageRequest(parsed, c.step.Params, tn, c.pageSize, "")
	if err != nil {
		t.Fatal(err)
	}
	res, err := execute(tx, plans, 0, 0, parsed, c.step, page, l.lead, c.readOnly, nil, nil, nil, nil)
	out := cacheRun{err: errorText(err), reads: fmt.Sprintf("%+v", tx.Reads())}
	if err == nil {
		res.Complete = nil
		out.result = fmt.Sprintf("%+v", res)
	}
	if !c.readOnly && err == nil {
		req, failure, err := tx.Request()
		// The writes have the numbers that each transaction takes from the
		// leader, such as row IDs, so the runs differ in them.
		out.commit = fmt.Sprintf("reads %+v, %d writes, %d mutations, %v, %v", req.Reads, len(req.Writes), len(req.Mutations), failure, err)
	}
	return out
}

// errorText returns the reason, the message, and the metadata of err, or
// "" for nil.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err.Error()
	}
	var md map[string]string
	for _, d := range e.Wire("t").Details() {
		if m, err := connectproto.UnmarshalErrorDetail(d); err == nil {
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				md = info.GetMetadata()
			}
		}
	}
	return fmt.Sprintf("%v: %s %v", e.Reason(), e.Error(), md)
}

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
