package conformance

import (
	"slices"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// columnsOf returns the columns of the view v with the names names, as a SELECT of them
// gives them.
func columnsOf(t *testing.T, v systemviews.View, names ...string) []*osmiav1.Column {
	t.Helper()
	all := viewColumns(v)
	out := make([]*osmiav1.Column, len(names))
	for i, name := range names {
		j := slices.IndexFunc(all, func(c *osmiav1.Column) bool { return c.GetName() == name })
		if j < 0 {
			t.Fatalf("the view %s has no column %s", v, name)
		}
		out[i] = all[j]
	}
	return out
}

// system.streams and system.stream_tenants count the scheduled events in
// event_count and size_bytes, and apart in scheduled_event_count, with the
// earliest visible_at of them in next_scheduled_at, NULL when there is none.
// unmatched_count counts the visible events alone. A tenant with scheduled
// events alone has a row. The columns change as the events are canceled,
// become visible, are truncated, and are purged.
func TestTheStreamViewsCountTheScheduledEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (retention = 'WORKQUEUE')"))
			advance := stopClock(t, c.configuration, cl, control)
			start, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			at := func(hours float64) *osmiav1.Value {
				return timestampValue(start.Add(time.Duration(hours*float64(time.Hour))).Unix(), 0)
			}
			// scheduled emits an event of the payload payload that becomes
			// visible hours after the start of the clock.
			scheduled := func(payload string, hours float64, returning string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO ev TYPE 's' PAYLOAD X'"+payload+"' VISIBLE AT ?"+returning, at(hours))
			}
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'v' PAYLOAD X'01'"), scheduled("02", 1, ""))
			res := cl.sendNotRecorded(t, inTenant("acme", scheduled("0304", 2, " RETURNING receipt"), scheduled("", 3, "")))
			receipt := receiptOf(t, res.GetResults()[0])
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev TYPE 'v' PAYLOAD X''"), scheduled("05", 4, ""))
			cl.emitIn(t, "gamma", scheduled("", 3.5, ""))

			streamCols := columnsOf(t, systemviews.Streams, "event_count", "size_bytes", "unmatched_count", "scheduled_event_count", "next_scheduled_at")
			streamSQL := "SELECT " + names(streamCols) + " FROM system.streams"
			stream := func(events, size, unmatched, sched uint64, next *osmiav1.Value) []*osmiav1.Row {
				return []*osmiav1.Row{values(uint64Value(events), uint64Value(size), uint64Value(unmatched), uint64Value(sched), next)}
			}
			tenantCols := columnsOf(t, systemviews.StreamTenants, "tenant", "event_count", "size_bytes", "unmatched_count", "scheduled_event_count", "next_scheduled_at")
			tenantSQL := "SELECT " + names(tenantCols) + " FROM system.stream_tenants"
			type tenantRow struct {
				events, size, unmatched, sched uint64
				next                           *osmiav1.Value
			}
			row := func(tenant *osmiav1.Value, r tenantRow) *osmiav1.Row {
				return values(tenant, uint64Value(r.events), uint64Value(r.size), uint64Value(r.unmatched), uint64Value(r.sched), r.next)
			}
			noTenant := tenantRow{2, 2, 1, 1, at(1)}
			acme := tenantRow{2, 2, 0, 2, at(2)}
			beta := tenantRow{2, 1, 1, 1, at(4)}
			gamma := tenantRow{1, 0, 0, 1, at(3.5)}
			check := func(s []*osmiav1.Row, tenants ...*osmiav1.Row) {
				t.Helper()
				cl.checkQueryIn(t, "", streamSQL, streamCols, s, true)
				cl.checkQueryIn(t, "", tenantSQL+" ORDER BY tenant NULLS FIRST", tenantCols, tenants, true)
			}

			check(stream(7, 5, 2, 5, at(1)), row(nullValue(), noTenant), row(stringValue("acme"), acme), row(stringValue("beta"), beta), row(stringValue("gamma"), gamma))
			cl.checkIn(t, "gamma", tenantSQL, tenantCols, []*osmiav1.Row{row(stringValue("gamma"), gamma)}, true)

			cl.emitIn(t, "acme", sqlStep("CANCEL ?", receipt))
			acme = tenantRow{1, 0, 0, 1, at(3)}
			check(stream(6, 3, 2, 4, at(1)), row(nullValue(), noTenant), row(stringValue("acme"), acme), row(stringValue("beta"), beta), row(stringValue("gamma"), gamma))

			advance(time.Hour)
			checkVisible(t, c, cl, "SELECT type FROM ev WHERE tenant IS NULL ORDER BY seq", typeColumn, typeRows("v", "s"))
			noTenant = tenantRow{2, 2, 2, 0, nullValue()}
			check(stream(6, 3, 3, 3, at(3)), row(nullValue(), noTenant), row(stringValue("acme"), acme), row(stringValue("beta"), beta), row(stringValue("gamma"), gamma))

			cl.batchIn(t, "acme", sqlStep("TRUNCATE STREAM ev"))
			check(stream(5, 3, 3, 2, at(3.5)), row(nullValue(), noTenant), row(stringValue("beta"), beta), row(stringValue("gamma"), gamma))

			cl.batchIn(t, "gamma", sqlStep("PURGE TENANT 'gamma'"))
			check(stream(4, 3, 3, 1, at(4)), row(nullValue(), noTenant), row(stringValue("beta"), beta))
		},
	})
}

// names returns the names of the columns cols, separated by commas.
func names(cols []*osmiav1.Column) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.GetName()
	}
	return strings.Join(out, ", ")
}
