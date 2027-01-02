package workload

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
)

// EventLogPrefix identifies EVENT objects created by the verification load.
const EventLogPrefix = "el_"

// Dedicated EVENT object names created by the verification load.
const (
	EventLogGlobal = "el_global"
	EventLogTenant = "el_keep"
	EventLogAge    = "el_age"
	EventLogTemp   = "el_tmp"
)

// EventLogShortMaxAge keeps el_age events expiring promptly so completion runs
// observe SceneEventMaxAgeChecked reliably.
const EventLogShortMaxAge = time.Second

const eventLogPurgeBase = "el-purge"

// IsEventLogName reports whether name belongs to an EVENT object of the load.
func IsEventLogName(name string) bool { return strings.HasPrefix(name, EventLogPrefix) }

// createEventLogSteps returns the CREATE EVENT DDL statements executed during
// load setup: Global, TENANT KEY, and short-max_age EVENT objects.
func createEventLogSteps() []history.Step {
	return []history.Step{
		{SQL: "CREATE EVENT IF NOT EXISTS " + EventLogGlobal + " (type STRING, payload BYTES, n INT64, CHECK (n >= 0)) SET max_bytes = 2MiB"},
		{SQL: "CREATE EVENT IF NOT EXISTS " + EventLogTenant + " (g h_tenant, type STRING, payload BYTES, n INT64, CHECK (n >= 0)) TENANT KEY (g) SET max_bytes = 2MiB, max_bytes_per_tenant = 1MiB"},
		{SQL: "CREATE EVENT IF NOT EXISTS " + EventLogAge + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) SET max_age = " + formatSecondsDuration(EventLogShortMaxAge) + ", max_bytes = 2MiB, max_bytes_per_tenant = 1MiB"},
	}
}

// EventLogFinalReads returns Queries reading every committed EVENT object in
// full after the load finishes.
func EventLogFinalReads(tenants []string) []TxOp {
	ops := []TxOp{
		QueryStepOp("", history.Step{SQL: "SELECT * FROM " + EventLogGlobal + " ORDER BY _seq"}),
		QueryStepOp("", history.Step{SQL: "CROSS TENANT SELECT * FROM " + EventLogTenant}),
		QueryStepOp("", history.Step{SQL: "CROSS TENANT SELECT * FROM " + EventLogAge}),
	}
	for _, tn := range tenants {
		ops = append(ops, QueryStepOp(tn, history.Step{SQL: "SELECT * FROM " + EventLogTenant + " ORDER BY _seq"}))
	}
	return ops
}

// AddEventLogOps appends a dedicated EVENT worker after AddKeys without
// disturbing existing PRNG streams. It covers ExecuteTx batches, interactive
// Transaction streams, Query range scans, VALUES and SELECT ... FROM <table>
// EMITs, writable _headers, RETURNING, mixed TABLE+EVENT transactions,
// TRUNCATE EVENT (EMIT->TRUNCATE and TRUNCATE->EMIT), CREATE/ALTER/DROP EVENT,
// short-max_age expiry, and PURGE TENANT FORCE on an isolated scratch tenant.
func (p *Planner) AddEventLogOps(rng *rand.Rand, l *TxLoad) {
	if len(p.Tenants) == 0 || len(p.Tables) == 0 || len(p.TenantTables) == 0 {
		return
	}
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	purgeTn := TenantOnShardOf(p.Layout, tn, eventLogPurgeBase)
	tbl := p.Tables[0]
	tTbl := p.TenantTables[0]
	typ := history.StringValue(EventTypes[0])
	hdr := func(k int) history.Value {
		entries := []history.MapEntry{{
			Key:   history.StringValue("trace"),
			Value: history.StringValue(fmt.Sprintf("tr-%d-%d", p.Markers+1, k)),
		}}
		return history.Value{Map: &entries}
	}
	tag := func(k int, suffix string) history.Value {
		return history.BytesValue([]byte(EventTag(p.Markers+1, k) + suffix))
	}
	mk := func() int64 { return p.Markers + 1 }
	keyBase := int64(UniqueKeys + 900000)

	ops := []TxOp{
		// Emit to short-max_age EVENT early so background expiry fires during the run.
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "EMIT INTO " + EventLogAge + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{typ, tag(0, "age")},
		}})...),
		// Mixed global TABLE write + EMIT INTO global EVENT with _headers and RETURNING _event_id.
		ExecuteTxOp("", p.Marked([]history.Step{
			{
				SQL:    "INSERT INTO " + tbl + " " + InsertColumns + " VALUES ($p1, $p2, true, 1)",
				Params: []history.Value{history.Int64Value(keyBase + mk()), p.Writer()},
			},
			{
				SQL:    "EMIT INTO " + EventLogGlobal + " (type, payload, n, _headers) VALUES ($p1, $p2, $p3, $p4) RETURNING _event_id",
				Params: []history.Value{typ, tag(0, "g"), history.Int64Value(7), hdr(0)},
			},
		})...),
		// ExecuteTx RETURNING commit-time columns (_seq, _emitted_at).
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "EMIT INTO " + EventLogTenant + " (type, payload, n, _headers) VALUES ($p1, $p2, $p3, $p4) RETURNING _seq, _emitted_at",
			Params: []history.Value{typ, tag(0, "tret"), history.Int64Value(3), hdr(1)},
		}})...),
		// EMIT INTO <event> (cols) SELECT ... FROM <table>.
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL:    "EMIT INTO " + EventLogGlobal + " (type, payload, n) SELECT 'order.created', CAST(w AS BYTES), n FROM " + tbl + " WHERE k = $p1 ORDER BY k",
			Params: []history.Value{history.Int64Value(0)},
		}})...),
		// Interactive Transaction with mixed TABLE write + EMIT INTO <event>.
		func() TxOp {
			steps := p.MarkedIn(tn, []history.Step{
				{
					SQL:    "INSERT INTO " + tTbl + " " + InsertColumns + " VALUES ($p1, $p2, true, 2)",
					Params: []history.Value{history.Int64Value(keyBase + mk()), p.Writer()},
				},
				{
					SQL:    "EMIT INTO " + EventLogTenant + " (type, payload, n) VALUES ($p1, $p2, $p3) RETURNING _event_id",
					Params: []history.Value{typ, tag(0, "itx"), history.Int64Value(5)},
				},
			})
			return InteractiveTxOp(tn, steps...)
		}(),
		// Query range scans over _seq and _emitted_at.
		QueryStepOp(tn, history.Step{
			SQL:    "SELECT * FROM " + EventLogTenant + " WHERE _seq >= $p1 ORDER BY _seq",
			Params: []history.Value{history.Uint64Value(1)},
		}),
		QueryStepOp("", history.Step{
			SQL:    "SELECT _seq, _emitted_at, type FROM " + EventLogGlobal + " WHERE _emitted_at >= $p1 ORDER BY _emitted_at",
			Params: []history.Value{history.TimestampValue(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC).Unix(), 0)},
		}),
		// Intra-batch EMIT -> TRUNCATE EVENT and TRUNCATE EVENT -> EMIT.
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{
			{
				SQL:    "EMIT INTO " + EventLogTenant + " (type, payload, n) VALUES ($p1, $p2, 1)",
				Params: []history.Value{typ, tag(0, "pre")},
			},
			{SQL: "TRUNCATE EVENT " + EventLogTenant},
			{
				SQL:    "EMIT INTO " + EventLogTenant + " (type, payload, n) VALUES ($p1, $p2, 2)",
				Params: []history.Value{typ, tag(1, "post")},
			},
		})...),
		// Isolated scratch-tenant EMIT + PURGE TENANT FORCE.
		ExecuteTxOp(purgeTn, p.MarkedIn(purgeTn, []history.Step{{
			SQL:    "EMIT INTO " + EventLogTenant + " (type, payload, n) VALUES ($p1, $p2, 9)",
			Params: []history.Value{typ, tag(0, "purge")},
		}})...),
		ExecuteTxOp(purgeTn, p.MarkedIn(purgeTn, []history.Step{{SQL: "PURGE TENANT FORCE"}})...),
		// CREATE / ALTER / DROP EVENT lifecycle.
		p.DDLOp([]history.Step{{SQL: "CREATE EVENT IF NOT EXISTS " + EventLogTemp + " (type STRING, payload BYTES) SET max_bytes = 1MiB"}}),
		p.DDLOp([]history.Step{{SQL: "ALTER EVENT " + EventLogTemp + " SET max_bytes = 2MiB"}}),
		p.DDLOp([]history.Step{{SQL: "DROP EVENT IF EXISTS " + EventLogTemp}}),
	}
	l.Workers = append(l.Workers, TxWorker{Entry: history.EntryGRPC, Ops: ops})
}
