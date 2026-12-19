package conformance

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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

// system.stream_stats and system.stream_tenants count the scheduled events in
// event_count, and apart in scheduled_event_count, with the earliest
// _visible_at of them in next_scheduled_at, NULL when there is none. A
// tenant with scheduled events alone has a row. The columns change as the
// events are canceled, become visible, are truncated, and are purged.
func TestTheStreamViewsCountTheScheduledEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+tenantEvents))
			advance := stopClock(t, c.configuration, cl, control)
			start, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			at := func(hours float64) *osmiav1.Value {
				return timestampValue(start.Add(time.Duration(hours*float64(time.Hour))).Unix(), 0)
			}
			// scheduled emits an event that becomes visible hours after the
			// start of the clock.
			scheduled := func(hours float64, returning string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO ev (type, payload) VALUES ('s', X'') VISIBLE AT $p1"+returning, at(hours))
			}
			cl.emitIn(t, "delta", sqlStep("EMIT INTO ev (type, payload) VALUES ('v', X'01')"), scheduled(1, ""))
			res := cl.sendNotRecorded(t, inTenant("acme", scheduled(2, " RETURNING _receipt"), scheduled(3, "")))
			receipt := receiptOf(t, res.GetResults()[0])
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev (type, payload) VALUES ('v', X'')"), scheduled(4, ""))
			cl.emitIn(t, "gamma", scheduled(3.5, ""))

			streamCols := columnsOf(t, systemviews.StreamStats, "event_count", "scheduled_event_count", "next_scheduled_at")
			streamSQL := "SELECT " + names(streamCols) + " FROM system.stream_stats"
			stream := func(events, sched uint64, next *osmiav1.Value) []*osmiav1.Row {
				return []*osmiav1.Row{values(uint64Value(events), uint64Value(sched), next)}
			}
			tenantCols := columnsOf(t, systemviews.StreamTenants, "tenant", "event_count", "scheduled_event_count", "next_scheduled_at")
			tenantSQL := "SELECT " + names(tenantCols) + " FROM system.stream_tenants"
			type tenantRow struct {
				events, sched uint64
				next          *osmiav1.Value
			}
			row := func(tenant string, r tenantRow) *osmiav1.Row {
				return values(stringValue(tenant), uint64Value(r.events), uint64Value(r.sched), r.next)
			}
			acme := tenantRow{2, 2, at(2)}
			beta := tenantRow{2, 1, at(4)}
			delta := tenantRow{2, 1, at(1)}
			gamma := tenantRow{1, 1, at(3.5)}
			check := func(s []*osmiav1.Row, tenants ...*osmiav1.Row) {
				t.Helper()
				cl.checkQueryIn(t, "", streamSQL, streamCols, s, true)
				cl.checkQueryIn(t, "", "CROSS TENANT "+tenantSQL+" ORDER BY tenant", tenantCols, tenants, true)
			}

			check(stream(7, 5, at(1)), row("acme", acme), row("beta", beta), row("delta", delta), row("gamma", gamma))
			cl.checkQueryIn(t, "gamma", tenantSQL, tenantCols, []*osmiav1.Row{row("gamma", gamma)}, true)

			cl.emitIn(t, "acme", sqlStep("CANCEL ON ev RECEIPT $p1", receipt))
			acme = tenantRow{1, 1, at(3)}
			check(stream(6, 4, at(1)), row("acme", acme), row("beta", beta), row("delta", delta), row("gamma", gamma))

			advance(time.Hour)
			checkVisible(t, c, cl, "CROSS TENANT SELECT type FROM ev WHERE ws = 'delta' ORDER BY _seq", typeColumn, typeRows("v", "s"))
			delta = tenantRow{2, 0, nullValue()}
			check(stream(6, 3, at(3)), row("acme", acme), row("beta", beta), row("delta", delta), row("gamma", gamma))

			cl.batchIn(t, "acme", sqlStep("TRUNCATE STREAM ev"))
			check(stream(5, 2, at(3.5)), row("beta", beta), row("delta", delta), row("gamma", gamma))

			cl.batchIn(t, "gamma", sqlStep("PURGE TENANT FORCE"))
			check(stream(4, 1, at(4)), row("beta", beta), row("delta", delta))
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
