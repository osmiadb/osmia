package workload

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ReclaimMarkerPrefix marks idempotency keys that identify marker-less exempt
// reclaim batches (such as TRUNCATE TABLE and PURGE TENANT FORCE under
// DISK_FULL) without colliding with DDLMarkerPrefix reuse probes.
const ReclaimMarkerPrefix = "reclaim-m-"

// ReclaimMarkerKey formats the idempotency key carrying marker m for a
// marker-less reclaim operation.
func ReclaimMarkerKey(m int64) string {
	return fmt.Sprintf("%s%d", ReclaimMarkerPrefix, m)
}

// ParseReclaimMarker parses a marker encoded with ReclaimMarkerPrefix.
func ParseReclaimMarker(key string) (int64, bool) {
	rest, ok := strings.CutPrefix(key, ReclaimMarkerPrefix)
	if !ok {
		return 0, false
	}
	m, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || m <= 0 {
		return 0, false
	}
	return m, true
}

// DiskFullDropTable and DiskFullTruncTable are dedicated tables used by
// FaultDiskFull runs to verify DROP TABLE and TRUNCATE TABLE reclaim paths
// without disturbing the load tables.
const (
	DiskFullDropTable  = "df_drop"
	DiskFullTruncTable = "df_trunc"
	DiskFullKeepEvent  = "df_ev_keep"
	DiskFullTruncEvent = "df_ev_trunc"
	DiskFullDropEvent  = "df_ev_drop"
)

const (
	diskFullOrgReceiver = "df-org"
	diskFullPurgeBase   = "df-purge"
)

// DiskFullPurgeTenant returns a tenant ref of the primary tenant type on the
// same shard as l.Tenants[0] for isolated PURGE TENANT reclaim checks.
func DiskFullPurgeTenant(l TxLoad) string {
	return TenantOnShardOf(l.Layout, l.Tenants[0], diskFullPurgeBase)
}

// DiskFullSetupOps builds the pre-injection setup operations for FaultDiskFull
// variant 0: scratch reclaim tables, a seeded isolated tenant, two deliverable
// events on GqueueName for in-window and post-recovery Consume checks, and a
// CLRows bulk insert into CLGlob followed by a Query gated on AwaitParts = 1 so
// columnar sealing finishes before free disk space is dropped.
func DiskFullSetupOps(l TxLoad, p *Planner, rng *rand.Rand) []TxOp {
	purgeTn := DiskFullPurgeTenant(l)
	clLo := CLBulkIDs + (p.Markers+1)*CLBulkSpan
	evTag := p.Markers + 1
	settle := QueryStepOp("", history.Step{
		SQL:    "SELECT id FROM " + CLGlob + " WHERE id >= $p1 ORDER BY id LIMIT 1",
		Params: []history.Value{history.Int64Value(clLo)},
	})
	settle.AwaitParts = 1
	return []TxOp{
		p.DDLOp([]history.Step{
			{SQL: "CREATE TABLE " + DiskFullDropTable + " (k INT64, v STRING, PRIMARY KEY (k))"},
			{SQL: "CREATE TABLE " + DiskFullTruncTable + " (k INT64, v STRING, PRIMARY KEY (k))"},
			{SQL: "CREATE EVENT " + DiskFullKeepEvent + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) SET max_bytes = 4MiB"},
			{SQL: "CREATE EVENT " + DiskFullTruncEvent + " (type STRING, payload BYTES) SET max_bytes = 4MiB"},
			{SQL: "CREATE EVENT " + DiskFullDropEvent + " (type STRING, payload BYTES) SET max_bytes = 4MiB"},
		}),
		ExecuteTxOp("", p.Marked([]history.Step{
			{SQL: "INSERT INTO " + DiskFullDropTable + " (k, v) VALUES (1, 'drop')"},
			{SQL: "INSERT INTO " + DiskFullTruncTable + " (k, v) VALUES (1, 'trunc')"},
			{SQL: "EMIT INTO " + DiskFullTruncEvent + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(EventTag(evTag, 2) + "et"))}},
			{SQL: "EMIT INTO " + DiskFullDropEvent + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(EventTag(evTag, 3) + "ed"))}},
		})...),
		ExecuteTxOp(purgeTn, p.MarkedIn(purgeTn, []history.Step{
			{SQL: "INSERT INTO " + l.TenantTables[0] + " " + InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(UniqueKeys + 1), p.Writer(), history.Int64Value(StartAmount)}},
			{SQL: "EMIT INTO " + DiskFullKeepEvent + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(EventTag(evTag, 4) + "ep"))}},
		})...),
		ExecuteTxOp("", p.Marked([]history.Step{
			{
				SQL:    "EMIT INTO " + GqueueName + " (type, payload) VALUES ($p1, $p2)",
				Params: []history.Value{history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(evTag, 0) + "c1"))},
			},
			{
				SQL:    "EMIT INTO " + GqueueName + " (type, payload) VALUES ($p1, $p2)",
				Params: []history.Value{history.StringValue(CwJobType), history.BytesValue([]byte(EventTag(evTag, 1) + "c2"))},
			},
		})...),
		ExecuteTxOp("", p.Marked([]history.Step{p.CLRows(rng, clLo)})...),
		settle,
	}
}

// DiskFullNonExemptOps builds mixed table, Stream, Queue, Outbox, pipelined
// Transaction, interactive Transaction, and long-TTL requests that must fail
// with DISK_FULL while free disk space is below disk_write_stop_bytes.
func DiskFullNonExemptOps(l TxLoad, p *Planner) []TxOp {
	tbl := l.Tables[0]
	tn := l.Tenants[0]
	streamTag := EventTag(p.Markers+1, 0)
	p.Markers++
	longTTL := ExecuteTxOp("", history.Step{SQL: "TRUNCATE TABLE " + DiskFullTruncTable})
	ex, _ := longTTL.ExecuteTx()
	ex.Idempotency = opt.Some(BatchIdempotency{Key: ReclaimMarkerKey(p.Markers), TTLSeconds: LongTTLSeconds})
	longTTL.Body = ex
	pipeSteps := p.Marked([]history.Step{
		{SQL: "INSERT INTO " + tbl + " " + InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(UniqueKeys + 2), p.Writer(), history.Int64Value(1)}},
	})
	pipelined := InteractiveTxOp("", pipeSteps...)
	txBody, _ := pipelined.Transaction()
	txBody.Pipeline = opt.Some(NewTxPipeline(len(pipeSteps)))
	pipelined.Body = txBody
	return []TxOp{
		ExecuteTxOp("", p.Marked([]history.Step{
			{SQL: "INSERT INTO " + tbl + " " + InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(UniqueKeys + 3), p.Writer(), history.Int64Value(1)}},
		})...),
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL:    "EMIT INTO " + GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(streamTag))},
		}})...),
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL:    "EMIT INTO " + GqueueName + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(CwJobType), history.BytesValue([]byte(streamTag + "q"))},
		}})...),
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "EMIT INTO " + DiskFullKeepEvent + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(streamTag + "ev"))},
		}})...),
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "EMIT ASYNC INTO " + OrgQueueName + " (g, type, payload) VALUES ($p1, $p2, $p3)",
			Params: []history.Value{history.StringValue(diskFullOrgReceiver), history.StringValue(CwJobType), history.BytesValue([]byte(streamTag + "o"))},
		}})...),
		pipelined,
		InteractiveTxOp("", p.Marked([]history.Step{
			{SQL: "UPDATE " + tbl + " SET n = n + 1, w = $p1 WHERE k = 0", Params: []history.Value{p.Writer()}},
		})...),
		longTTL,
	}
}

// DiskFullReclaimOps builds exempt read and reclaim operations (Query,
// TRUNCATE TABLE, PURGE TENANT FORCE, and catalog DROP TABLE) that must
// succeed while free disk space is below disk_write_stop_bytes. The reclaim
// batches carry short-TTL reclaim marker idempotency keys instead of
// marker-table inserts so txcheck attributes their commits without writing
// non-exempt rows.
func DiskFullReclaimOps(l TxLoad, p *Planner) []TxOp {
	purgeTn := DiskFullPurgeTenant(l)
	keyedReclaim := func(tn string, step history.Step) TxOp {
		p.Markers++
		op := ExecuteTxOp(tn, step)
		ex, _ := op.ExecuteTx()
		ex.Idempotency = opt.Some(BatchIdempotency{Key: ReclaimMarkerKey(p.Markers), TTLSeconds: ShortTTLSeconds})
		op.Body = ex
		return op
	}
	return []TxOp{
		QueryStepOp("", SelectAll(l.Tables[0])),
		keyedReclaim("", history.Step{SQL: "TRUNCATE TABLE " + DiskFullTruncTable}),
		keyedReclaim("", history.Step{SQL: "TRUNCATE EVENT " + DiskFullTruncEvent}),
		keyedReclaim(purgeTn, history.Step{SQL: "PURGE TENANT FORCE"}),
		p.DDLOp([]history.Step{{SQL: "DROP TABLE " + DiskFullDropTable}}),
		p.DDLOp([]history.Step{{SQL: "DROP EVENT " + DiskFullDropEvent}}),
	}
}

// DiskFullPostRecoveryOps builds mixed table, Stream, Queue, Outbox, and
// pipelined Transaction commits executed immediately after free disk space is
// restored above disk_write_stop_bytes.
func DiskFullPostRecoveryOps(l TxLoad, p *Planner) []TxOp {
	tbl := l.Tables[0]
	tn := l.Tenants[0]
	streamTag := EventTag(p.Markers+1, 1)
	pipeSteps := p.Marked([]history.Step{
		{SQL: "INSERT INTO " + tbl + " " + InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(UniqueKeys + 10), p.Writer(), history.Int64Value(2)}},
	})
	pipelined := InteractiveTxOp("", pipeSteps...)
	txBody, _ := pipelined.Transaction()
	txBody.Pipeline = opt.Some(NewTxPipeline(len(pipeSteps)))
	pipelined.Body = txBody
	return []TxOp{
		ExecuteTxOp("", p.Marked([]history.Step{
			{SQL: "INSERT INTO " + tbl + " " + InsertColumns + " VALUES ($p1, $p2, NULL, $p3)", Params: []history.Value{history.Int64Value(UniqueKeys + 11), p.Writer(), history.Int64Value(2)}},
		})...),
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL:    "EMIT INTO " + GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(streamTag))},
		}})...),
		ExecuteTxOp("", p.Marked([]history.Step{{
			SQL:    "EMIT INTO " + GqueueName + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(CwJobType), history.BytesValue([]byte(streamTag + "q"))},
		}})...),
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "EMIT INTO " + DiskFullKeepEvent + " (type, payload) VALUES ($p1, $p2)",
			Params: []history.Value{history.StringValue(EventTypes[0]), history.BytesValue([]byte(streamTag + "ev"))},
		}})...),
		ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "EMIT ASYNC INTO " + OrgQueueName + " (g, type, payload) VALUES ($p1, $p2, $p3)",
			Params: []history.Value{history.StringValue(diskFullOrgReceiver), history.StringValue(CwJobType), history.BytesValue([]byte(streamTag + "o"))},
		}})...),
		pipelined,
	}
}
