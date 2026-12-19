package workload

import (
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
)

// The queries of the load of a run on a server read more than one table, or
// one table in more than one step: EXISTS, IN, IN with a tuple on its left,
// and subqueries that give one value, which read the rows of the levels
// around them or not, in WHERE and in the items of SELECT; semi-joins, which
// the server reads in one of two ways, also over the target of a link to a
// UNIQUE constraint; WITH; UNION and UNION ALL; LIMIT, with
// ORDER BY and without it; GROUP BY, HAVING, and the aggregate functions
// count, sum, avg, min, and max; and DISTINCT. They read the tables of the
// data. Some narrow the read of a table to a range of its keys, to one key,
// or to the keys of IN, so that a write outside those keys does not
// conflict with them, and the others read the whole table. The statements that write with queries
// are INSERT ... SELECT, an UPDATE whose condition or value has a subquery,
// and a DELETE whose condition has one. Many writes have RETURNING.
//
// Before each request of a worker, the worker sends a request with queries
// in about one in queryOpOneIn: a Query; a batch that only reads; a batch
// that reads with queries, and then writes rows as the other batches do; or
// a batch that writes with queries. A batch goes as a Transaction with the
// same statements as the batches of the load do.
//
// A subquery that gives one value without an aggregate function, and a
// query with LIMIT and ORDER BY, read only tables whose rows each have
// their own key for the request: the
// tables without a tenant column, and with a tenant ID the tables with one.
// So a subquery gives at most one row, and ORDER BY of the key decides the
// rows of LIMIT.

// queryOpOneIn says how often a worker sends a request with queries.
const queryOpOneIn = 4

// queryOp returns the next request of a worker with queries, with the
// random numbers of rng.
func (p *Planner) QueryOp(rng *rand.Rand) TxOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	var op TxOp
	switch k := rng.IntN(100); {
	case k < 25:
		return TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{p.query(rng, tn, tn == "")}}
	case k < 40:
		steps := []history.Step{p.query(rng, tn, false)}
		if rng.IntN(3) == 0 {
			steps = append(steps, p.query(rng, tn, false))
		}
		if rng.IntN(4) > 0 {
			steps = p.MarkedIn(tn, steps)
		}
		op = TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: steps}
	case k < 65:
		op = TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, append([]history.Step{p.query(rng, tn, false)}, p.Writes(rng, tn)...))}
	default:
		op = TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, p.queryWrites(rng, tn))}
	}
	if rng.IntN(100) < SameStatementsPercent {
		op.Method, op.Rollback = history.MethodTransaction, rng.IntN(rollbackOneIn) == 0
	}
	return op
}

// queryGen writes the text of a statement and its parameters, in the order
// of the text.
type queryGen struct {
	p         *Planner
	r         *rand.Rand
	tn        string
	queryOnly bool
	sql       strings.Builder
	params    []history.Value
}

// w writes the texts.
func (g *queryGen) w(texts ...string) {
	for _, t := range texts {
		g.sql.WriteString(t)
	}
}

// v writes a parameter with the value v.
func (g *queryGen) v(v history.Value) {
	g.sql.WriteString(Mark(len(g.params)))
	g.params = append(g.params, v)
}

// step returns the statement.
func (g *queryGen) step() history.Step { return history.Step{SQL: g.sql.String(), Params: g.params} }

// any returns a table of the data scoped to the query: tenant tables when
// g.tn is non-empty, and shared tables when g.tn is "". A Query without a
// tenant reads no tenant table: it reads the Global Shard alone.
func (g *queryGen) any() string {
	var names, permanent []string
	switch {
	case g.tn != "":
		names = g.p.TenantTables
		permanent = g.p.TenantTables[:SetupTenantTables]
	default:
		names = slices.Concat(g.p.Tables, g.p.Dropped)
		permanent = g.p.Tables[:g.p.Created]
	}
	if g.r.IntN(4) > 0 {
		names = permanent
	}
	return names[g.r.IntN(len(names))]
}

// keyed returns a table of the data whose rows each have their own key for
// the request: shared tables when g.tn is "", or tenant tables when g.tn is
// non-empty.
func (g *queryGen) keyed() string {
	names := g.p.TablesFor(g.tn)
	return names[g.r.IntN(len(names))]
}

// hotRange returns the bounds of a range of the hot keys.
func (g *queryGen) hotRange() (lo, hi int64) {
	lo = int64(g.r.IntN(g.p.Hot))
	return lo, lo + 1 + int64(g.r.IntN(g.p.Hot))
}

// narrow writes a condition on the key of x that narrows the read of x: a
// range of the hot keys, a range of the keys of the batches alone, one hot
// key, or two hot keys with IN.
func (g *queryGen) narrow(x string) {
	switch g.r.IntN(5) {
	case 0, 4:
		lo, hi := g.hotRange()
		g.w(x, ".k >= ")
		g.v(history.Int64Value(lo))
		g.w(" AND ", x, ".k < ")
		g.v(history.Int64Value(hi))
	case 1:
		lo := UniqueKeys + int64(g.r.IntN(int(g.p.Markers+1)*RowsPerBatch))
		g.w(x, ".k >= ")
		g.v(history.Int64Value(lo))
		g.w(" AND ", x, ".k < ")
		g.v(history.Int64Value(lo + 4*RowsPerBatch))
	case 2:
		g.w(x, ".k = ")
		g.v(g.p.HotKey(g.r))
	default:
		g.w(x, ".k IN (")
		g.v(g.p.HotKey(g.r))
		g.w(", ")
		g.v(g.p.HotKey(g.r))
		g.w(")")
	}
}

// where writes WHERE with a condition that narrows the read of x, in about
// half of the calls, and else nothing, so that the read of x is wide.
func (g *queryGen) where(x string) {
	if g.r.IntN(2) == 0 {
		g.w(" WHERE ")
		g.narrow(x)
	}
}

// query returns a query of the load in a request with the tenant ID tn, or
// with none when tn is "".
func (p *Planner) query(rng *rand.Rand, tn string, queryOnly bool) history.Step {
	g := &queryGen{p: p, r: rng, tn: tn, queryOnly: queryOnly}
	switch rng.IntN(23) {
	case 21:
		// IN with a tuple on its left: with a list of tuples, which hold
		// NULL, and with a query of as many columns.
		g.w("SELECT x.k, x.b, x.n FROM ", g.any(), " AS x WHERE ")
		if rng.IntN(2) == 0 {
			g.w("(x.b, x.k) IN ((TRUE, ")
			g.v(p.HotKey(rng))
			g.w("), (NULL, ")
			g.v(p.HotKey(rng))
			g.w("), (")
			if rng.IntN(3) == 0 {
				g.v(history.NullValue())
			} else {
				g.v(history.BoolValue(rng.IntN(2) == 0))
			}
			g.w(", ")
			g.v(p.HotKey(rng))
			g.w("))")
			break
		}
		g.w("(x.n, x.k) ")
		if rng.IntN(3) == 0 {
			g.w("NOT ")
		}
		g.w("IN (SELECT y.n, y.k FROM ", g.any(), " AS y")
		g.where("y")
		g.w(")")
	case 22:
		// Semi-joins: EXISTS whose subquery compares the row around it with
		// equality alone, and compares its own columns with a parameter,
		// over the target of a link to a UNIQUE constraint when the rules
		// of the tables run, and a tuple IN over the same keys.
		if p.Rules != nil && tn == "" {
			if rng.IntN(2) == 0 {
				g.w("SELECT ch.id, ch.pu FROM ", NcTable, " AS ch WHERE EXISTS (SELECT 1 FROM ", NpTable, " AS x WHERE x.u = ch.pu AND x.c >= ")
				g.v(history.Int64Value(int64(rng.IntN(3))))
				g.w(")")
				break
			}
			g.w("SELECT ch.id, ch.p FROM ", NcTable, " AS ch WHERE (ch.p, ch.pu) IN (SELECT x.id, x.u FROM ", NpTable, " AS x WHERE x.c >= ")
			g.v(history.Int64Value(int64(rng.IntN(3))))
			g.w(")")
			break
		}
		g.w("SELECT x.k, x.n FROM ", g.any(), " AS x WHERE EXISTS (SELECT 1 FROM ", g.any(), " AS y WHERE y.k = x.k AND y.n >= ")
		g.v(history.Int64Value(StartAmount))
		g.w(")")
		if rng.IntN(2) == 0 {
			g.w(" LIMIT ")
			g.v(history.Int64Value(int64(1 + rng.IntN(3))))
		}
	case 19:
		// Arrays and Maps that can be NULL: a CASE without ELSE, NULLIF,
		// and a subquery of one value that finds no row, of the values of a
		// row, and has() over them, with one parameter in two places.
		g.w("SELECT x.k, CASE WHEN x.b THEN ARRAY[x.n, ")
		at := len(g.params)
		g.v(history.Int64Value(StartAmount))
		g.w("] END AS arr, NULLIF(ARRAY[x.n], ARRAY[x.n + ", Mark(at), " - ", Mark(at), "]) AS other, CASE WHEN x.b IS NOT NULL THEN MAP['n' => x.n, 'm' => ", Mark(at), "] END AS m, (SELECT ARRAY[y.n] FROM ", g.keyed(), " AS y WHERE y.k = x.k + ")
		g.v(history.Int64Value(int64(UniqueKeys)))
		g.w(") AS none, has(CASE WHEN x.b THEN ARRAY[x.n] END, ", Mark(at), ") AS found FROM ", g.any(), " AS x")
		g.where("x")
	case 20:
		// OPTIONAL terms that the request gives, gives as NULL, or leaves
		// out, beside a required range.
		g.w("SELECT x.k, x.b, x.n FROM ", g.any(), " AS x WHERE ")
		g.narrow("x")
		g.w(" AND OPTIONAL (x.b IS NOT DISTINCT FROM ")
		g.v(flagParam(rng))
		g.w(") AND OPTIONAL (has(")
		g.v(omitOr(rng, amountsParam(rng)))
		g.w(", x.n))")
	case 0:
		// The value of a row of a second table, and the rows of the first
		// that have one.
		y := g.keyed()
		g.w("SELECT x.k AS xk, x.n, (SELECT y.n FROM ", y, " AS y WHERE y.k = x.k) AS yn FROM ", g.any(), " AS x WHERE EXISTS (SELECT 1 FROM ", y, " AS y WHERE y.k = x.k")
		if rng.IntN(2) == 0 {
			g.w(" AND y.n >= x.n")
		}
		g.w(")")
		if rng.IntN(2) == 0 {
			g.w(" AND ")
			g.narrow("x")
		}
	case 1:
		g.w("SELECT x.k, x.w, (SELECT max(y.w) FROM ", g.any(), " AS y WHERE y.k = x.k")
		if rng.IntN(2) == 0 {
			g.w(" AND y.b IS NOT NULL")
		}
		g.w(") AS yw FROM ", g.any(), " AS x")
		g.where("x")
	case 2:
		g.w("SELECT x.k, (SELECT count(*) FROM ", g.any(), " AS y WHERE ")
		g.narrow("y")
		g.w(") AS yc FROM ", g.any(), " AS x WHERE ")
		g.narrow("x")
	case 3:
		g.w("SELECT x.k, (SELECT max(y.n) FROM ", g.any(), " AS y WHERE y.k = x.k AND EXISTS (SELECT 1 FROM ", g.any(), " AS z WHERE z.k = y.k AND z.n > ")
		g.v(history.Int64Value(StartAmount))
		g.w(")) AS m FROM ", g.any(), " AS x")
		g.where("x")
	case 4:
		g.w("SELECT x.k, x.n FROM ", g.any(), " AS x WHERE ")
		if rng.IntN(2) == 0 {
			g.narrow("x")
			g.w(" AND ")
		}
		if rng.IntN(3) == 0 {
			g.w("NOT ")
		}
		if rng.IntN(3) == 0 {
			g.w("EXISTS (SELECT y.k FROM ", g.any(), " AS y WHERE ")
			g.narrow("y")
			g.w(")")
			break
		}
		g.w("EXISTS (SELECT 1 FROM ", g.any(), " AS y WHERE y.k = x.k")
		if rng.IntN(2) == 0 {
			g.w(" AND y.n >= x.n")
		}
		g.w(")")
	case 5:
		g.w("SELECT x.k, x.b FROM ", g.any(), " AS x WHERE ")
		switch rng.IntN(3) {
		case 0:
			g.w("x.b ")
			if rng.IntN(2) == 0 {
				g.w("NOT ")
			}
			g.w("IN (SELECT y.b FROM ", g.any(), " AS y")
			g.where("y")
			g.w(")")
		case 1:
			g.w("x.k IN (SELECT y.k FROM ", g.any(), " AS y WHERE y.n >= ")
			g.v(history.Int64Value(StartAmount))
			g.w(")")
		default:
			g.narrow("x")
			g.w(" AND x.n IN (SELECT y.n FROM ", g.any(), " AS y WHERE y.k = x.k)")
		}
	case 6:
		if rng.IntN(2) == 0 {
			g.w("SELECT x.k, x.n, (SELECT y.n FROM ", g.keyed(), " AS y WHERE y.k = x.k) AS yn FROM ", g.any(), " AS x")
			g.where("x")
			break
		}
		g.w("SELECT x.k, x.w FROM ", g.any(), " AS x WHERE x.n >= (SELECT y.n FROM ", g.keyed(), " AS y WHERE y.k = ")
		g.v(p.HotKey(rng))
		g.w(")")
	case 7:
		g.w("WITH c AS (SELECT x.k, x.n, x.b FROM ", g.any(), " AS x")
		g.where("x")
		switch rng.IntN(3) {
		case 0:
			g.w(") SELECT c.k, c.n FROM c WHERE c.k IN (SELECT y.k FROM ", g.any(), " AS y)")
		case 1:
			g.w(") SELECT * FROM c WHERE c.b IS NULL")
		default:
			g.w("), d AS (SELECT c.k, c.n FROM c WHERE c.n >= ")
			g.v(history.Int64Value(StartAmount))
			g.w(") SELECT d.k FROM d UNION SELECT c.k FROM c WHERE c.b")
		}
	case 8:
		parts := 2 + rng.IntN(2)
		col := "k, x.n"
		if rng.IntN(3) == 0 {
			col = "b"
		}
		for i := range parts {
			if i > 0 {
				g.w(" UNION ")
				if rng.IntN(2) == 0 {
					g.w("ALL ")
				}
			}
			g.w("SELECT x.", col, " FROM ", g.any(), " AS x")
			g.where("x")
		}
	case 9:
		g.w("SELECT x.k AS xk, x.n FROM ", g.keyed(), " AS x")
		g.where("x")
		g.orderLimit()
	case 10:
		g.w("SELECT x.k AS xk, (SELECT y.n FROM ", g.keyed(), " AS y WHERE y.k = x.k) AS yn FROM ", g.keyed(), " AS x")
		g.where("x")
		g.orderLimit()
	case 11:
		g.w("SELECT x.k, x.n FROM ", g.any(), " AS x")
		g.where("x")
		g.w(" LIMIT ")
		g.v(history.Int64Value(int64(rng.IntN(4))))
	case 12:
		g.w("SELECT x.k FROM ", g.any(), " AS x WHERE EXISTS (SELECT 1 FROM ", g.any(), " AS y WHERE y.k = x.k) LIMIT ")
		g.v(history.Int64Value(int64(1 + rng.IntN(3))))
	case 13:
		g.w("SELECT x.b, count(*), sum(x.n), min(x.n), max(x.n), avg(x.n) FROM ", g.any(), " AS x")
		g.where("x")
		g.w(" GROUP BY x.b")
		if rng.IntN(2) == 0 {
			g.w(" HAVING count(*) >= ")
			g.v(history.Int64Value(int64(1 + rng.IntN(3))))
		}
	case 14:
		g.w("SELECT count(*), count(DISTINCT x.b), sum(x.n), min(x.w) FROM ", g.any(), " AS x WHERE x.k IN (SELECT y.k FROM ", g.any(), " AS y)")
	case 15:
		g.w("SELECT x.k, (SELECT max(y.n) FROM ", g.any(), " AS y WHERE y.k = x.k) AS m FROM ", g.any(), " AS x")
		g.where("x")
	case 16:
		// Multi-index AND / OR / NOT over indexed columns b and n.
		g.w("SELECT x.k, x.b, x.n FROM ", g.any(), " AS x WHERE (x.b = true OR x.n >= ")
		g.v(history.Int64Value(StartAmount - int64(rng.IntN(10))))
		g.w(") AND NOT (x.b IS NULL)")
	case 17:
		g.w("SELECT x.k, x.b, x.n FROM ", g.any(), " AS x WHERE NOT (x.b = false) AND (x.n >= ")
		lo := StartAmount - int64(5+rng.IntN(10))
		g.v(history.Int64Value(lo))
		g.w(" AND x.n < ")
		g.v(history.Int64Value(lo + int64(10+rng.IntN(20))))
		g.w(")")
	default:
		if rng.IntN(2) == 0 {
			g.w("SELECT DISTINCT x.b FROM ", g.any(), " AS x")
			g.where("x")
			break
		}
		g.w("SELECT DISTINCT x.n FROM ", g.any(), " AS x WHERE EXISTS (SELECT 1 FROM ", g.any(), " AS y WHERE y.k = x.k)")
	}
	return g.step()
}

// orderLimit writes ORDER BY of the column xk of the result, in either
// order, with LIMIT.
func (g *queryGen) orderLimit() {
	g.w(" ORDER BY xk")
	if g.r.IntN(2) == 0 {
		g.w(" DESC")
	}
	g.w(" LIMIT ")
	g.v(history.Int64Value(int64(1 + g.r.IntN(3))))
}

// queryWrites returns one or two statements that write with queries in a
// batch with the tenant ID tn, or with none when tn is "": INSERT ...
// SELECT of rows at hot keys into the keys of the batch alone; an UPDATE of
// a hot row whose condition has EXISTS, or that sets its amount to the
// amount of a hot row that a subquery reads, or from the number of the rows
// that a subquery counts; a DELETE of the hot rows that a subquery finds;
// or an INSERT, an UPDATE, or a DELETE. The statements
// without a subquery have RETURNING, and the others in about half of them.
func (p *Planner) queryWrites(rng *rand.Rand, tn string) []history.Step {
	var steps []history.Step
	row := 0
	for range 1 + rng.IntN(2) {
		g := &queryGen{p: p, r: rng, tn: tn}
		name := p.TableFor(rng, tn)
		hasSubquery := false
		switch k := rng.IntN(100); {
		case k < 35 && row < RowsPerBatch:
			row += g.insertSelect(row)
			hasSubquery = true
		case k < 55:
			hasSubquery = true
			g.w("UPDATE ", name, " SET n = n + ")
			g.v(history.Int64Value(int64(rng.IntN(11) - 5)))
			g.w(", w = ")
			g.v(p.Writer())
			g.w(" WHERE k = ")
			g.v(p.HotKey(rng))
			g.w(" AND ")
			if rng.IntN(3) == 0 {
				g.w("NOT ")
			}
			g.w("EXISTS (SELECT 1 FROM ", g.any(), " AS y WHERE y.k = ", name, ".k AND y.n >= ")
			g.v(history.Int64Value(StartAmount))
			g.w(")")
		case k < 70:
			hasSubquery = true
			g.w("UPDATE ", name, " SET n = coalesce((SELECT y.n FROM ", g.keyed(), " AS y WHERE y.k = ")
			g.v(p.HotKey(rng))
			g.w("), n), w = ")
			g.v(p.Writer())
			g.w(" WHERE k = ")
			g.v(p.HotKey(rng))
		case k < 72:
			hasSubquery = true
			lo, hi := g.hotRange()
			g.w("UPDATE ", name, " SET n = (SELECT count(*) FROM ", g.any(), " AS y WHERE y.k >= ")
			g.v(history.Int64Value(lo))
			g.w(" AND y.k < ")
			g.v(history.Int64Value(hi))
			g.w(") + ")
			g.v(history.Int64Value(StartAmount))
			g.w(", w = ")
			g.v(p.Writer())
			g.w(" WHERE k = ")
			g.v(p.HotKey(rng))
		case k < 75:
			hasSubquery = true
			lo, hi := g.hotRange()
			g.w("DELETE FROM ", name, " WHERE k IN (SELECT y.k FROM ", g.any(), " AS y WHERE y.k >= ")
			g.v(history.Int64Value(lo))
			g.w(" AND y.k < ")
			g.v(history.Int64Value(hi))
			g.w(" AND y.b IS NULL)")
		case k < 85:
			g.w("UPDATE ", name, " SET n = n + ")
			g.v(history.Int64Value(int64(rng.IntN(11) - 5)))
			g.w(", w = ")
			g.v(p.Writer())
			g.w(" WHERE k = ")
			g.v(p.HotKey(rng))
		case k < 90 || row+2 > RowsPerBatch:
			g.w("DELETE FROM ", name, " WHERE k = ")
			g.v(p.HotKey(rng))
		default:
			s, n := p.Insert(rng, g.any(), row, tn)
			row += n
			g.w(s.SQL)
			g.params = s.Params
		}
		if !hasSubquery || rng.IntN(2) == 0 {
			g.returning()
		}
		steps = append(steps, g.step())
	}
	return steps
}

// returning writes RETURNING with every column, or with some of them.
func (g *queryGen) returning() {
	if g.r.IntN(2) == 0 {
		g.w(" RETURNING *")
		return
	}
	g.w(" RETURNING k, n, w")
}

// insertSelect writes INSERT ... SELECT that copies the rows at a range of
// the hot keys of a table, with values of a second table, into a table at the
// keys of the batch alone, from the row number row of the batch, or that
// writes one row of aggregate functions of those rows. It returns the
// number of the rows that it can write.
func (g *queryGen) insertSelect(row int) int {
	p := g.p
	lo := int64(g.r.IntN(p.Hot))
	n := 1 + g.r.IntN(min(RowsPerBatch-row, p.Hot-int(lo)))
	base := int64(UniqueKeys) + (p.Markers+1)*RowsPerBatch + int64(row) - lo
	tables := p.TablesFor(g.tn)
	target := tables[g.r.IntN(len(tables))]
	g.w("INSERT INTO ", target, " ", InsertColumns, " SELECT ")
	if g.r.IntN(3) == 0 {
		g.v(history.Int64Value(base + lo))
		g.w(", ")
		g.v(p.Writer())
		g.w(", max(x.b), count(*) FROM ", g.any(), " AS x WHERE x.k >= ")
		g.v(history.Int64Value(lo))
		g.w(" AND x.k < ")
		g.v(history.Int64Value(lo + int64(n)))
		return 1
	}
	g.v(history.Int64Value(base))
	g.w(" + x.k, ")
	g.v(p.Writer())
	y := ""
	if g.r.IntN(2) == 0 {
		g.w(", x.b, x.n FROM ", g.keyed(), " AS x")
	} else {
		y = g.keyed()
		g.w(", (SELECT y.b FROM ", y, " AS y WHERE y.k = x.k), x.n + (SELECT y.n FROM ", y, " AS y WHERE y.k = x.k) FROM ", g.keyed(), " AS x")
	}
	g.w(" WHERE x.k >= ")
	g.v(history.Int64Value(lo))
	g.w(" AND x.k < ")
	g.v(history.Int64Value(lo + int64(n)))
	if y != "" {
		g.w(" AND EXISTS (SELECT 1 FROM ", y, " AS y WHERE y.k = x.k)")
	}
	return n
}
