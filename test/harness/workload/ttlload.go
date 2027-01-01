package workload

import (
	"bytes"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// NewTxLoadWithTTL builds the load of NewTxLoadWithPlanner together with
// TTLCreateSteps and a trailing TTLPlan worker so selected multi-shard runs
// exercise table TTL without enabling background TTL scans on every run.
func NewTxLoadWithTTL(seed uint64, layout sqlmodel.TenantLayout) (TxLoad, *Planner) {
	l, p := newBaseTxLoad(seed, layout, true)
	AddDMLBlindspotOps(seedRand(seed, StreamDMLBlindspots), p, &l)
	return l, p
}

// Fixed table and tenant names used by the table TTL workload.
const (
	TTLRowTable     = "ttl_row"
	TTLTenantTable  = "ttl_tn"
	TTLFencedTenant = "ttl-fenced-0"

	ttlLargeBytes = 700
	ttlPastTS     = "2020-01-01T00:00:00Z"
	ttlFutureTS   = "2099-01-01T00:00:00Z"
)

// TTLOpKind identifies a table TTL workload operation specification built by
// free functions (keeping *workload.Planner's method count unchanged).
type TTLOpKind uint8

const (
	TTLOpRowDelete TTLOpKind = iota + 1
	TTLOpFenceInsert
	TTLOpPauseBackground
	TTLOpResumeBackground
)

// TTLOpSpec describes one deterministic table TTL, fence, or background
// quiescence step specification.
type TTLOpSpec struct {
	Kind      TTLOpKind
	Tenant    string
	SQL       string
	Params    []history.Value
	IsControl bool
	Action    string
}

// TTLBigBytes returns a BYTES value larger than the 512-byte external-cell
// threshold filled with b.
func TTLBigBytes(b byte) history.Value {
	return history.BytesValue(bytes.Repeat([]byte{b}, ttlLargeBytes))
}

// TTLCreateSteps returns the DDL statements creating the row TTL workload
// tables (a global table and a tenanted table, each with external >512 B
// columns and a secondary index).
func TTLCreateSteps() []history.Step {
	return []history.Step{
		{SQL: "CREATE TABLE " + TTLRowTable + " (id INT64, exp TIMESTAMP, kind STRING, big BYTES, PRIMARY KEY (id), INDEX (kind)) SET ttl = exp"},
		{SQL: "CREATE TABLE " + TTLTenantTable + " (g h_tenant, id INT64, row_exp Nullable(TIMESTAMP), note STRING, big BYTES, PRIMARY KEY (id), INDEX (note)) TENANT KEY (g) SET ttl = row_exp"},
	}
}

// PlanTTLOp builds one deterministic TTL, tenant-fence, or background-pause
// specification for kind. It is a free function so workload.Planner gains no
// methods.
func PlanTTLOp(kind TTLOpKind, tenant string, id int64, rowTS string) TTLOpSpec {
	switch kind {
	case TTLOpRowDelete:
		return TTLOpSpec{
			Kind: kind,
			SQL:  "INSERT INTO " + TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + rowTS + "', $p2, $p3)",
			Params: []history.Value{
				history.Int64Value(id),
				history.StringValue("emit"),
				TTLBigBytes('r'),
			},
		}
	case TTLOpFenceInsert:
		if tenant == "" {
			tenant = TTLFencedTenant
		}
		return TTLOpSpec{
			Kind:   kind,
			Tenant: tenant,
			SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, note, big) VALUES ($p1, TIMESTAMP '" + rowTS + "', $p2, $p3)",
			Params: []history.Value{
				history.Int64Value(id),
				history.StringValue("old"),
				TTLBigBytes('t'),
			},
		}
	case TTLOpPauseBackground:
		return TTLOpSpec{
			Kind:      kind,
			SQL:       ActionPause + " " + KindBackground,
			IsControl: true,
			Action:    ActionPause,
		}
	case TTLOpResumeBackground:
		return TTLOpSpec{
			Kind:      kind,
			SQL:       ActionResume + " " + KindBackground,
			IsControl: true,
			Action:    ActionResume,
		}
	default:
		return TTLOpSpec{}
	}
}

// TTLPlan returns a fixed sequential workload inserting expired, NULL, and
// future rows across TTLRowTable and TTLTenantTable (with >512 B payloads). It
// is a free function so workload.Planner gains no methods.
func TTLPlan(p *Planner) []TxOp {
	rowOp := ExecuteTxOp("", p.Marked([]history.Step{
		{
			SQL:    "INSERT INTO " + TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + ttlPastTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(1), history.StringValue("emit"), TTLBigBytes('e')},
		},
		{
			SQL:    "INSERT INTO " + TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + ttlPastTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(2), history.StringValue("skip"), TTLBigBytes('s')},
		},
		{
			SQL:    "INSERT INTO " + TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + ttlFutureTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(3), history.StringValue("emit"), TTLBigBytes('f')},
		},
	})...)
	rowOp.MinLatestCatalog = true

	ops := []TxOp{rowOp}
	if len(p.Tenants) > 0 {
		tn := p.Tenants[0]
		tnOp := ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{
			{
				SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, note, big) VALUES ($p1, TIMESTAMP '" + ttlPastTS + "', $p2, $p3)",
				Params: []history.Value{history.Int64Value(1), history.StringValue("expired"), TTLBigBytes('m')},
			},
			{
				SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, note, big) VALUES ($p1, $p2, $p3, $p4)",
				Params: []history.Value{history.Int64Value(2), history.NullValue(), history.StringValue("keep"), TTLBigBytes('n')},
			},
			{
				SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, note, big) VALUES ($p1, TIMESTAMP '" + ttlFutureTS + "', $p2, $p3)",
				Params: []history.Value{history.Int64Value(3), history.StringValue("future"), TTLBigBytes('p')},
			},
		})...)
		tnOp.MinLatestCatalog = true
		ops = append(ops, tnOp)
	}
	return ops
}

// TTLQuiesceSteps returns the ordered sequence of control and insert specs for
// exercising PAUSE BACKGROUND / RESUME BACKGROUND around table TTL expiration.
func TTLQuiesceSteps(id int64, pastTS string) []TTLOpSpec {
	return []TTLOpSpec{
		PlanTTLOp(TTLOpPauseBackground, "", 0, ""),
		PlanTTLOp(TTLOpRowDelete, "", id, pastTS),
		PlanTTLOp(TTLOpResumeBackground, "", 0, ""),
	}
}
