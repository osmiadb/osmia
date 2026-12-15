package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The load of the analytic queries writes and reads the tables of
// analyticsCreateSteps: an_plan, a SHARED table of plans; for each tenant
// type of anTypes, one of each base type, an_org_<type>, whose one row for
// each tenant links to a plan without ENFORCED, and an_ev_<type>, whose
// events link to the row of their tenant by the TENANT KEY column alone;
// and an_g, a GLOBAL table of events. A plan has offsets of each type of a
// column of the events, from small ones to ones next to the ends of the
// ranges of the types, and NULL. The tenant anDangling has no row in
// an_org_<type>, so the paths over its links give NULL, and the other
// tenants change their plans.
//
// The workers send queries that group the events with GROUP BY ... FILL of
// date_trunc in the time zones of anZones, across their changes of the
// offset, or of time_bucket, with aggregate functions with FILTER, with
// approx_count_distinct, and with approx_percentile: with a tenant, without
// one on an_g, and CROSS TENANT, also with a condition on the TENANT KEY
// column that narrows the tenants. They send pairs of reads in one batch
// (foldPairTag): a condition over the path of the links into an_plan, which
// is constant for each tenant, such as <col> + <path> < $bound, and the
// same condition with the value from a subquery. They send the first of a
// pair alone too, with a tenant and CROSS TENANT. They send queries that the
// rules of FILL refuse, and approx_percentile with a p outside 0 to 1. The
// load keeps the buckets of a FILL that succeeds at anMaxBuckets or fewer.

// The tables of the load of the analytic queries but those of each tenant
// type (anOrg, anEv).
const (
	anPlan = "an_plan"
	anGlob = "an_g"
)

// anTypes are the tenant types of the tables of the analytic queries:
// STRING, INT64, UINT64, and UUID.
var anTypes = []string{"h_org", "h_acct", "h_member", "h_dev"}

// anOrg returns the table of the rows of the tenants of the tenant type tt,
// and anEv the table of their events.
func anOrg(tt string) string { return "an_org_" + strings.TrimPrefix(tt, "h_") }
func anEv(tt string) string  { return "an_ev_" + strings.TrimPrefix(tt, "h_") }

// anTenants are the tenants of the load of the analytic queries: the
// tenants of ktTenants of the types of anTypes. anDangling has no row in
// the table of its tenant type.
var anTenants = slices.DeleteFunc(slices.Clone(ktTenants), func(tn string) bool { return !slices.Contains(anTypes, check.RefTypeName(tn)) })

const anDangling = "h_acct/-9"

// anPlans are the plans of an_plan: id, active, and the offsets off_i
// (INT64), off_u (UINT64), off_d (DECIMAL(38, 2)), off_f (FLOAT64), and keep
// (INTERVAL), as SQL. Plan 3 and plan 4 are next to the ends of the ranges,
// so that an event with a value past a small one overflows, and plan 5 has
// no offset.
var anPlans = [][]string{
	{"1", "TRUE", "10", "10", "0.50", "0.25", "INTERVAL '100 seconds'"},
	{"2", "FALSE", "-1000", "0", "-3.25", "-2.5", "INTERVAL '1 day'"},
	{"3", "TRUE", "9223372036854775802", "18446744073709551610", "999999999999999999999999999999999999.00", "1.7e308", "INTERVAL '3652000 days'"},
	{"4", "TRUE", "-9223372036854775803", "0", "-999999999999999999999999999999999999.00", "-1.7e308", "INTERVAL '-3652000 days'"},
	{"5", "FALSE", "NULL", "NULL", "NULL", "NULL", "NULL"},
}

// anPlanColumns are the offsets of an_plan, and the column of the events
// that each offset adds to.
var anPlanColumns = []struct{ off, col string }{
	{"off_i", "n"}, {"off_u", "u"}, {"off_d", "d"}, {"off_f", "f"}, {"keep", "at"}, {"keep", "day"},
}

// anEventColumns are the columns of the events, in the order of anRow.
const anEventColumns = "id, at, day, n, u, d, f, s, o, w"

// analyticsCreateSteps returns the statements that create the tables of
// the load of the analytic queries. The tenant types come before them.
func analyticsCreateSteps() []history.Step {
	steps := []history.Step{
		{SQL: "CREATE TABLE " + anPlan + " (id INT64, active BOOL, off_i Nullable(INT64), off_u Nullable(UINT64), off_d Nullable(DECIMAL(38, 2)), off_f Nullable(FLOAT64), keep Nullable(INTERVAL), w STRING, PRIMARY KEY (id)) SHARED"},
		{SQL: "CREATE TABLE " + anGlob + " (id INT64, at TIMESTAMP, day DATE, n INT64, u UINT64, d DECIMAL(38, 2), f FLOAT64, s STRING, o Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (at))"},
	}
	for _, tt := range anTypes {
		steps = append(steps,
			history.Step{SQL: "CREATE TABLE " + anOrg(tt) + " (tn " + tt + ", plan_id Nullable(INT64), w STRING, PRIMARY KEY (tn), LINK plan (plan_id) TO " + anPlan + ") TENANT KEY (tn)"},
			history.Step{SQL: "CREATE TABLE " + anEv(tt) + " (tn " + tt + ", id INT64, at TIMESTAMP, day DATE, n INT64, u UINT64, d DECIMAL(38, 2), f FLOAT64, s STRING, o Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (at), INDEX (day), INDEX (n), INDEX (u), INDEX (d), INDEX (f), LINK org (tn) TO " + anOrg(tt) + ") TENANT KEY (tn)"})
	}
	return steps
}

// analyticsSharedSetup returns the statements of the setup batch without a
// tenant that insert the plans and the first events of an_g.
func (p *planner) analyticsSharedSetup(rng *rand.Rand) []history.Step {
	rows := make([]string, len(anPlans))
	for i, pl := range anPlans {
		rows[i] = "(" + strings.Join(pl, ", ") + ", $p1)"
	}
	w := p.writer()
	return []history.Step{
		{SQL: "INSERT INTO " + anPlan + " (id, active, off_i, off_u, off_d, off_f, keep, w) VALUES " + strings.Join(rows, ", "), Params: []history.Value{w}},
		p.anInsert(rng, anGlob, 0, 8),
	}
}

// analyticsTenantSetup returns the setup batches of the tenants of
// anTenants: the row of each tenant but anDangling, with a plan, and its
// first events.
func (p *planner) analyticsTenantSetup(rng *rand.Rand) []txOp {
	var ops []txOp
	for i, tn := range anTenants {
		tt := check.RefTypeName(tn)
		var steps []history.Step
		if tn != anDangling {
			steps = append(steps, history.Step{SQL: "INSERT INTO " + anOrg(tt) + " (plan_id, w) VALUES ($p1, $p2)", Params: []history.Value{history.Int64Value(int64(1 + i%len(anPlans))), p.writer()}})
		}
		steps = append(steps, p.anInsert(rng, anEv(tt), 0, 8))
		ops = append(ops, txOp{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), minLatestCatalog: true})
	}
	return ops
}

// analyticsOp returns the requests of one step of a worker of the load of
// the analytic queries.
func (p *planner) analyticsOp(rng *rand.Rand) []txOp {
	tn := anTenants[rng.IntN(len(anTenants))]
	tt := check.RefTypeName(tn)
	switch k := rng.IntN(100); {
	case k < 15:
		return []txOp{{method: history.MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, p.anWrites(rng, tn))}}
	case k < 20:
		return []txOp{{method: history.MethodExecuteTx, steps: p.marked(p.anSharedWrites(rng))}}
	case k < 40:
		return []txOp{{method: history.MethodQuery, tenant: tn, steps: []history.Step{p.anFill(rng, anEv(tt), "")}}}
	case k < 50:
		return []txOp{{method: history.MethodQuery, steps: []history.Step{p.anFill(rng, anGlob, "")}}}
	case k < 58:
		return []txOp{{method: history.MethodQuery, steps: []history.Step{p.anFill(rng, anEv(tt), "CROSS TENANT ")}}}
	case k < 68:
		return []txOp{{method: history.MethodQuery, tenant: tn, steps: []history.Step{p.anSketches(rng, anEv(tt), "")}}}
	case k < 76:
		return []txOp{{method: history.MethodQuery, steps: []history.Step{p.anSketches(rng, anEv(tt), "CROSS TENANT ")}}}
	case k < 80:
		return []txOp{{method: history.MethodQuery, steps: []history.Step{p.anSketches(rng, anGlob, "")}}}
	case k < 92:
		return []txOp{p.anFoldPair(rng, tn)}
	}
	return []txOp{p.anRefused(rng, tn)}
}

// anWrites returns the statements of a batch with the tenant tn: inserts
// and deletes of its events, and a change of its plan.
func (p *planner) anWrites(rng *rand.Rand, tn string) []history.Step {
	tt := check.RefTypeName(tn)
	steps := []history.Step{p.anInsert(rng, anEv(tt), p.markers+1, 1+rng.IntN(4))}
	switch rng.IntN(4) {
	case 0:
		steps = append(steps, history.Step{SQL: "DELETE FROM " + anEv(tt) + " WHERE id = $p1", Params: []history.Value{history.Int64Value(int64(rng.IntN(8)))}})
	case 1:
		if tn != anDangling {
			steps = append(steps, history.Step{SQL: "UPDATE " + anOrg(tt) + " SET plan_id = $p1, w = $p2", Params: []history.Value{anPlanID(rng), p.writer()}})
		}
	}
	return steps
}

// anSharedWrites returns the statements of a batch without a tenant: an
// insert of events of an_g, or a change of the INT64 offset of plan 1 or
// plan 2 to a small one or NULL. An event overflows with no offset of plan
// 1 or plan 2, and the plans that overflow do not change, so that only a
// change of an event or of the plan of a tenant, in the shard of the
// tenant, makes a read of the events overflow or stop to overflow.
func (p *planner) anSharedWrites(rng *rand.Rand) []history.Step {
	if rng.IntN(2) == 0 {
		return []history.Step{p.anInsert(rng, anGlob, p.markers+1, 1+rng.IntN(4))}
	}
	off := history.Int64Value(int64(rng.IntN(41) - 20))
	if rng.IntN(4) == 0 {
		off = history.NullValue()
	}
	return []history.Step{{SQL: "UPDATE " + anPlan + " SET off_i = $p1, w = $p2 WHERE id = $p3", Params: []history.Value{off, p.writer(), history.Int64Value(int64(1 + rng.IntN(2)))}}}
}

// anPlanID returns a plan of an_plan, or now and then NULL or a plan that
// does not exist, which the link without ENFORCED allows.
func anPlanID(rng *rand.Rand) history.Value {
	switch rng.IntN(8) {
	case 0:
		return history.NullValue()
	case 1:
		return history.Int64Value(int64(len(anPlans) + 1))
	}
	return history.Int64Value(int64(1 + rng.IntN(len(anPlans))))
}

// anInsert returns an insert of n events into the table name, with the IDs
// from 8 times m on, which no other insert of the load writes, as m is the
// marker of its batch.
func (p *planner) anInsert(rng *rand.Rand, name string, m int64, n int) history.Step {
	var b strings.Builder
	b.WriteString("INSERT INTO " + name + " (" + anEventColumns + ") VALUES ")
	var params []history.Value
	w := p.writer()
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		row := anRow(rng, 8*m+int64(i), w)
		b.WriteString("(" + check.ParamMarks(len(params), len(row)) + ")")
		params = append(params, row...)
	}
	return history.Step{SQL: b.String(), Params: params}
}

// anWindows are the spans of time of the events, in Unix seconds, around
// changes of the offsets of the zones of anZones: the day that
// Pacific/Apia skipped, the starts of daylight saving time in
// America/New_York and Europe/London, the end of it in Pacific/Chatham,
// whose clock goes back from 03:45 to 02:45, and in Australia/Lord_Howe,
// whose clock goes back by 30 minutes, and the end of it in
// America/New_York.
var anWindows = [][2]int64{
	{1324944000, 1325548800}, // 2011-12-27 to 2012-01-03
	{1772668800, 1773187200}, // 2026-03-05 to 2026-03-11
	{1774483200, 1775001600}, // 2026-03-26 to 2026-04-01
	{1775174400, 1775606400}, // 2026-04-03 to 2026-04-08
	{1793145600, 1793664000}, // 2026-10-29 to 2026-11-04
}

// anZones are the time zones of date_trunc of the load.
var anZones = []string{"UTC", "America/New_York", "Europe/London", "Pacific/Chatham", "Pacific/Apia", "Australia/Lord_Howe", "Asia/Kathmandu"}

// anRow returns the values of anEventColumns of an event with the ID id
// and the writer w: a time in a window of anWindows, small numbers, from
// which plan 3 and plan 4 overflow, FLOAT64 values that include a
// subnormal one and one from which plan 3 overflows, and DECIMAL values of
// each scale up to 2.
func anRow(rng *rand.Rand, id int64, w history.Value) []history.Value {
	win := anWindows[rng.IntN(len(anWindows))]
	at := win[0] + rng.Int64N(win[1]-win[0])
	ts := history.TimestampValue(at, int32(rng.IntN(4))*250_000_000)
	day := anDay(at)
	floats := []float64{0, 0.1, -2.5, 3, 1e-310, 123456.75, -0.001, 7e300, 1e308}
	decs := []string{"0.00", "1.5", "1.50", "-2.25", "10", "0.01", "99.99"}
	strs := []string{"a", "b", "c", "ab", "", "é"}
	o := history.NullValue()
	if rng.IntN(3) > 0 {
		o = history.Int64Value(int64(rng.IntN(7) - 3))
	}
	return []history.Value{
		history.Int64Value(id), ts, day,
		history.Int64Value(int64(rng.IntN(41) - 20)),
		history.Uint64Value(uint64(rng.IntN(21))),
		history.DecimalValue(decs[rng.IntN(len(decs))]),
		history.Float64Value(floats[rng.IntN(len(floats))]),
		history.StringValue(strs[rng.IntN(len(strs))]),
		o, w,
	}
}

// anDay returns the DATE of the instant at, in Unix seconds, in UTC.
func anDay(at int64) history.Value {
	d, ok := timeval.DateFromDays(sqlmodel.FloorDiv(at, 86400))
	if !ok {
		panic(fmt.Sprintf("harness: the load makes a DATE of the instant %d, outside the range of DATE", at))
	}
	return sqlmodel.DateValue(d)
}

// anMaxBuckets is the most buckets of a FILL of the load that succeeds.
const anMaxBuckets = 2000

// anFill returns a query of the events of the table name with GROUP BY ...
// FILL, CROSS TENANT when cross is "CROSS TENANT ".
func (p *planner) anFill(rng *rand.Rand, name, cross string) history.Step {
	g := &queryGen{p: p, r: rng}
	g.w(cross, "SELECT ")
	var key string
	timeBucket := rng.IntN(3) == 0
	win := anWindows[rng.IntN(len(anWindows))]
	var unit, zone string
	var spanMax int64
	if timeBucket {
		widths := []struct {
			text   string
			micros int64
		}{{"15 minutes", 15 * 60e6}, {"1 hour", 3600e6}, {"90 seconds", 90e6}, {"1 day 2 hours", 26 * 3600e6}}
		wd := widths[rng.IntN(len(widths))]
		key = "time_bucket(INTERVAL '" + wd.text + "', e.at"
		if rng.IntN(2) == 0 {
			key += ", " + check.Mark(len(g.params))
			g.params = append(g.params, history.TimestampValue(win[0]+rng.Int64N(3600), int32(rng.IntN(1000))*1000))
		}
		key += ")"
		unit, spanMax = wd.text, (anMaxBuckets-2)*wd.micros/1e6
	} else {
		units := []struct {
			name string
			size int64
		}{{"second", 1}, {"minute", 60}, {"hour", 3600}, {"day", 86400}, {"week", 7 * 86400}, {"month", 31 * 86400}, {"quarter", 92 * 86400}, {"year", 366 * 86400}}
		u := units[rng.IntN(len(units))]
		unit, spanMax = u.name, (anMaxBuckets-2)*u.size
		zone = quote(anZones[rng.IntN(len(anZones))])
		if rng.IntN(2) == 0 {
			zone = check.Mark(len(g.params))
			g.params = append(g.params, history.StringValue(anZones[rng.IntN(len(anZones))]))
		}
		key = "date_trunc('" + unit + "', e.at, " + zone + ")"
	}
	g.w(key, " AS b, count(*) AS c, count(*) FILTER (WHERE e.n > ")
	g.v(history.Int64Value(int64(rng.IntN(21) - 10)))
	g.w(") AS big, sum(e.n) FILTER (WHERE e.o IS NOT NULL) AS so, min(e.n) AS lo, approx_count_distinct(e.s) AS ds, approx_percentile(e.f, 0.5) AS pf FROM ", name, " AS e")
	from := win[0] + rng.Int64N(win[1]-win[0])
	span := min(rng.Int64N(win[1]-win[0]+1), spanMax)
	if rng.IntN(8) == 0 {
		span = 0
	}
	fromV := history.TimestampValue(from, int32(rng.IntN(1000))*1000)
	toV := history.TimestampValue(from+span, int32(rng.IntN(1000))*1000)
	if span == 0 {
		toV = fromV
	}
	at := len(g.params)
	g.params = append(g.params, fromV, toV)
	if rng.IntN(2) == 0 {
		g.w(" WHERE e.at >= ", check.Mark(at), " AND e.at < ", check.Mark(at+1))
	}
	g.w(" GROUP BY b FILL FROM ", check.Mark(at), " TO ", check.Mark(at+1))
	if timeBucket {
		g.w(" STEP '", unit, "'")
	} else {
		step := unit
		if rng.IntN(2) == 0 {
			step += "s"
		}
		g.w(" STEP '1 ", step, "' TIME ZONE ", zone)
	}
	switch rng.IntN(4) {
	case 0:
		g.w(" HAVING count(*) = 0")
	case 1:
		g.w(" HAVING count(*) FILTER (WHERE e.n > 0) >= 1 OR count(*) = 0")
	}
	if rng.IntN(2) == 0 {
		g.w(" ORDER BY b")
	}
	return g.step()
}

// anSketches returns a query of the events of the table name with the
// sketch aggregates and FILTER, grouped by a small key or not grouped,
// CROSS TENANT when cross is "CROSS TENANT ", which then can narrow the
// tenants by a condition on the TENANT KEY column.
func (p *planner) anSketches(rng *rand.Rand, name, cross string) history.Step {
	g := &queryGen{p: p, r: rng}
	grouped := rng.IntN(2) == 0
	g.w(cross, "SELECT ")
	if grouped {
		g.w("e.n % 3 AS k, ")
	}
	ps := []string{"0", "0.25", "0.5", "0.9", "0.999", "1"}
	g.w("count(*) AS c, approx_count_distinct(e.s) AS ds, approx_count_distinct(e.d) FILTER (WHERE e.f > 0) AS dd, approx_count_distinct(e.f) AS df, approx_count_distinct(e.at) AS dt",
		", approx_percentile(e.f, ", ps[rng.IntN(len(ps))], ") AS pf, approx_percentile(e.n, ", ps[rng.IntN(len(ps))], ") FILTER (WHERE e.o > 0) AS pn",
		", approx_percentile(e.d, ", ps[rng.IntN(len(ps))], ") AS pd, approx_percentile(e.u, ", ps[rng.IntN(len(ps))], ") AS pu",
		", sum(100 / e.n) FILTER (WHERE e.n <> 0) AS q, count(e.o) FILTER (WHERE e.s = 'a' OR e.o < 0) AS co FROM ", name, " AS e")
	var conds []string
	if cross != "" && rng.IntN(2) == 0 {
		tt := strings.TrimPrefix(name, "an_ev_")
		var ids []history.Value
		for _, tn := range anTenants {
			if strings.TrimPrefix(check.RefTypeName(tn), "h_") == tt {
				v, err := tenantKeyValue(tn)
				if err == nil {
					ids = append(ids, v)
				}
			}
		}
		if len(ids) > 0 {
			ops := []string{" = ", " <> ", " < ", " >= "}
			conds = append(conds, "e.tn"+ops[rng.IntN(len(ops))]+check.Mark(len(g.params)))
			g.params = append(g.params, ids[rng.IntN(len(ids))])
		}
	}
	if rng.IntN(3) == 0 {
		conds = append(conds, "e.n >= "+check.Mark(len(g.params)))
		g.params = append(g.params, history.Int64Value(int64(rng.IntN(21)-10)))
	}
	if len(conds) > 0 {
		g.w(" WHERE ", strings.Join(conds, " AND "))
	}
	if grouped {
		g.w(" GROUP BY k")
		if rng.IntN(2) == 0 {
			g.w(" HAVING approx_count_distinct(e.s) FILTER (WHERE e.n > 0) >= 1")
		}
	}
	return g.step()
}

// tenantKeyValue returns the value of the TENANT KEY column of the rows of
// the tenant ref tn, of the base type of its tenant type.
func tenantKeyValue(tn string) (history.Value, error) {
	_, id, _ := strings.Cut(tn, sqlmodel.TenantRefSep)
	switch check.RefTypeName(tn) {
	case "h_acct":
		n, err := strconv.ParseInt(id, 10, 64)
		return history.Int64Value(n), err
	case "h_member":
		n, err := strconv.ParseUint(id, 10, 64)
		return history.Uint64Value(n), err
	case "h_dev":
		return history.UUIDValue(id), nil
	}
	return history.StringValue(id), nil
}

// anFoldPair returns a read-only batch with the tenant tn of the two reads
// of foldPairTag: a condition over the links of the events into an_plan,
// and the same condition with the value of a subquery of an_plan. Now and
// then it returns a Query of the first alone instead: with tn, or CROSS
// TENANT, which reads the events of every tenant of the tenant type of tn,
// each with its own plan. Most conditions are <col> + <path> < $bound,
// whose bound is next to the values of the column, so that the condition is
// TRUE for some events and FALSE for others, and plan 3 and plan 4
// overflow. The others test a value of the plan alone, which is constant
// for each tenant.
func (p *planner) anFoldPair(rng *rand.Rand, tn string) txOp {
	tt := check.RefTypeName(tn)
	sub := func(off string) string {
		return "(SELECT x." + off + " FROM " + anPlan + " AS x WHERE x.id = e.org.plan_id)"
	}
	col, folded, other := "n", "e.org.plan.active = TRUE", sub("active")+" = TRUE"
	var params []history.Value
	switch rng.IntN(6) {
	case 0:
	case 1:
		folded, other = "e.org.plan.off_i IS NULL", sub("off_i")+" IS NULL"
	default:
		pc := anPlanColumns[rng.IntN(len(anPlanColumns))]
		ops := []string{" < ", " <= ", " > ", " >= "}
		op := ops[rng.IntN(len(ops))]
		bounds := map[string]history.Value{
			"n":   history.Int64Value(int64(rng.IntN(41) - 20)),
			"u":   history.Uint64Value(uint64(rng.IntN(41))),
			"d":   history.DecimalValue(fmt.Sprintf("%d.%02d", rng.IntN(21)-10, rng.IntN(100))),
			"f":   history.Float64Value(float64(rng.IntN(21) - 10)),
			"at":  history.TimestampValue(anWindows[rng.IntN(len(anWindows))][0]+rng.Int64N(7*86400), 0),
			"day": anDay(anWindows[rng.IntN(len(anWindows))][0] + rng.Int64N(7*86400)),
		}
		sign := " + "
		if pc.col == "at" || pc.col == "day" || rng.IntN(2) == 0 {
			sign = []string{" + ", " - "}[rng.IntN(2)]
		}
		col = pc.col
		folded = "e." + pc.col + sign + "e.org.plan." + pc.off + op + "$p1"
		other = "e." + pc.col + sign + sub(pc.off) + op + "$p1"
		params = []history.Value{bounds[pc.col]}
	}
	read := func(cond string) history.Step {
		return history.Step{SQL: check.FoldPairTag + "SELECT e.id, e." + col + " FROM " + anEv(tt) + " AS e WHERE " + cond, Params: params}
	}
	q := read(folded)
	q.SQL = strings.TrimPrefix(q.SQL, check.FoldPairTag)
	switch rng.IntN(6) {
	case 0, 1:
		q.SQL = "CROSS TENANT " + q.SQL
		return txOp{method: history.MethodQuery, steps: []history.Step{q}}
	case 2:
		return txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{q}}
	}
	return txOp{method: history.MethodExecuteTx, tenant: tn, readOnly: true, steps: []history.Step{read(folded), read(other)}}
}

// anRefused returns a Query of anRefusals with the tenant tn.
func (p *planner) anRefused(rng *rand.Rand, tn string) txOp {
	ops := anRefusals(tn, anWindows[rng.IntN(len(anWindows))][0])
	return ops[rng.IntN(len(ops))]
}

// anRefusals returns the Queries with the tenant tn that the server
// refuses, over a day from the instant from, in Unix seconds: a rule of FILL
// broken, which INVALID_REQUEST or INVALID_VALUE refuses, or
// approx_percentile with a p outside 0 to 1, which VALUE_OUT_OF_RANGE
// refuses.
func anRefusals(tn string, from int64) []txOp {
	ev := anEv(check.RefTypeName(tn))
	f, to := history.TimestampValue(from, 0), history.TimestampValue(from+86400, 0)
	sel := "SELECT date_trunc('hour', e.at, 'UTC') AS b, count(*) AS c FROM " + ev + " AS e GROUP BY b FILL FROM $p1 TO $p2 "
	tb := "SELECT time_bucket(INTERVAL '1 hour', e.at) AS b, count(*) AS c FROM " + ev + " AS e GROUP BY b FILL FROM $p1 TO $p2 "
	query := func(sql string, params ...history.Value) txOp {
		return txOp{method: history.MethodQuery, tenant: tn, steps: []history.Step{{SQL: sql, Params: params}}}
	}
	request := func(sql string, params ...history.Value) txOp {
		op := query(sql, params...)
		op.refusal = true
		return op
	}
	return []txOp{
		request(sel+"STEP '1 day' TIME ZONE 'UTC'", f, to),
		request(sel+"STEP '1 hour'", f, to),
		request(sel+"STEP '1 hour' TIME ZONE 'Europe/London'", f, to),
		request(tb+"STEP '1 hour' TIME ZONE 'UTC'", f, to),
		request("SELECT time_bucket($p3, e.at) AS b, count(*) AS c FROM "+ev+" AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", f, to, intervalValue(1800e6)),
		request("SELECT e.at AS b, count(*) AS c FROM "+ev+" AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour'", f, to),
		query(sel+"STEP '2 hours' TIME ZONE 'UTC'", f, to),
		query(sel+"STEP '1 hour' TIME ZONE 'UTC'", to, f),
		query(sel+"STEP '1 hour' TIME ZONE 'UTC'", history.NullValue(), to),
		query("SELECT date_trunc('hour', e.at, $p3) AS b, count(*) AS c FROM "+ev+" AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE $p3", f, to, history.StringValue("Mars/Olympus_Mons")),
		query(tb+"STEP '-1 hour'", f, to),
		query("SELECT approx_percentile(e.f, 1.5) AS q FROM " + ev + " AS e"),
		query("SELECT approx_percentile(e.f, -0.1) AS q FROM " + ev + " AS e"),
	}
}
