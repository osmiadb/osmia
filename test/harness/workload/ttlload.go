package workload

import (
	"bytes"
	"strings"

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

// Fixed table, stream, and tenant names used by the table TTL workload.
const (
	TTLRowTable     = "ttl_row"
	TTLColTable     = "ttl_col"
	TTLTenantTable  = "ttl_tn"
	TTLHookStream   = "ev_ttl_del"
	TTLFencedTenant = "ttl-fenced-0"

	ttlLargeBytes = 700
	ttlPastTS     = "2020-01-01T00:00:00Z"
	ttlFutureTS   = "2099-01-01T00:00:00Z"
)

// TTLHookStreamShape defines the event schema emitted by TTLRowTable's
// ON DELETE EMIT INTO hook.
var TTLHookStreamShape = EventShape{
	Cols:  "(type STRING, payload BYTES)",
	Names: []string{"type", "payload"},
}

// TTLStreams registers TTLHookStream so StreamSpecOf resolves it during
// CREATE STREAM validation without exposing it to random streamload mutations.
var TTLStreams = []StreamSpec{{
	Name:     TTLHookStream,
	Shape:    TTLHookStreamShape,
	Settings: "max_size = '16 MiB'",
	MaxSize:  16 << 20,
}}

// TTLOpKind identifies a table TTL workload operation specification built by
// free functions (keeping *workload.Planner's method count unchanged).
type TTLOpKind uint8

const (
	TTLOpRowDelete TTLOpKind = iota + 1
	TTLOpColumnUpdate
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

// TTLBigString returns a STRING value larger than the 512-byte external-cell
// threshold repeating ch.
func TTLBigString(ch string) history.Value {
	return history.StringValue(strings.Repeat(ch, ttlLargeBytes))
}

// TTLCreateSteps returns the DDL statements creating the TTL workload stream
// and tables (Row TTL with ON DELETE hook, Column TTL with replacement,
// GENERATED column, index, unique constraint, and external >512 B columns, and
// a tenanted mixed Row/Column TTL table).
func TTLCreateSteps() []history.Step {
	return []history.Step{
		{SQL: "CREATE STREAM " + TTLHookStream + " " + TTLHookStreamShape.Cols + " WITH (" + TTLStreams[0].Settings + ")"},
		{SQL: "CREATE TABLE " + TTLRowTable + " (id INT64, exp TIMESTAMP, kind STRING, big BYTES, PRIMARY KEY (id), INDEX (kind), TTL (exp), ON DELETE EMIT INTO " + TTLHookStream + " (type, payload) VALUES (kind, big) WHERE (kind = 'emit'))"},
		{SQL: "CREATE TABLE " + TTLColTable + " (id INT64, exp TIMESTAMP, big BYTES TTL (exp) SET X'0102', tag STRING TTL (exp) SET 'expired', gen_tag STRING AS (tag || '_g') STORED, keep_big STRING, uq Nullable(STRING) TTL (exp) SET NULL, PRIMARY KEY (id), INDEX (tag), UNIQUE (uq))"},
		{SQL: "CREATE TABLE " + TTLTenantTable + " (g h_tenant, id INT64, row_exp Nullable(TIMESTAMP), col_exp Nullable(TIMESTAMP), note STRING TTL (col_exp) SET '', big BYTES, PRIMARY KEY (id), INDEX (note), TTL (row_exp)) TENANT KEY (g)"},
	}
}

// PlanTTLOp builds one deterministic TTL, tenant-fence, or background-pause
// specification for kind. It is a free function so workload.Planner gains no
// methods.
func PlanTTLOp(kind TTLOpKind, tenant string, id int64, rowTS, colTS string) TTLOpSpec {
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
	case TTLOpColumnUpdate:
		return TTLOpSpec{
			Kind: kind,
			SQL:  "INSERT INTO " + TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + colTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{
				history.Int64Value(id),
				TTLBigBytes('c'),
				history.StringValue("active"),
				TTLBigString("k"),
				history.StringValue("u"),
			},
		}
	case TTLOpFenceInsert:
		if tenant == "" {
			tenant = TTLFencedTenant
		}
		return TTLOpSpec{
			Kind:   kind,
			Tenant: tenant,
			SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, col_exp, note, big) VALUES ($p1, TIMESTAMP '" + rowTS + "', TIMESTAMP '" + colTS + "', $p2, $p3)",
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

// TTLPlan returns a fixed sequential workload inserting expired and future rows
// across TTLRowTable (including ON DELETE hook emit and WHERE-false rows with
// >512 B payloads), TTLColTable (including >512 B replacement, GENERATED
// recomputation, index and unique updates, untouched >512 B cell preservation,
// and an idempotent no-op row), and TTLTenantTable (Row TTL precedence over
// Column TTL and Column TTL with NULL row deadline). It is a free function so
// workload.Planner gains no methods.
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

	colOp := ExecuteTxOp("", p.Marked([]history.Step{
		{
			SQL:    "INSERT INTO " + TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + ttlPastTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{history.Int64Value(1), TTLBigBytes('b'), history.StringValue("active"), TTLBigString("k"), history.StringValue("u1")},
		},
		{
			SQL:    "INSERT INTO " + TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + ttlPastTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{history.Int64Value(2), history.BytesValue([]byte{0x01, 0x02}), history.StringValue("expired"), history.StringValue("stay"), history.NullValue()},
		},
		{
			SQL:    "INSERT INTO " + TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + ttlFutureTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{history.Int64Value(3), TTLBigBytes('z'), history.StringValue("future"), TTLBigString("q"), history.StringValue("u3")},
		},
	})...)
	colOp.MinLatestCatalog = true

	ops := []TxOp{rowOp, colOp}
	if len(p.Tenants) > 0 {
		tn := p.Tenants[0]
		tnOp := ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{
			{
				SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, col_exp, note, big) VALUES ($p1, TIMESTAMP '" + ttlPastTS + "', TIMESTAMP '" + ttlPastTS + "', $p2, $p3)",
				Params: []history.Value{history.Int64Value(1), history.StringValue("both"), TTLBigBytes('m')},
			},
			{
				SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, col_exp, note, big) VALUES ($p1, $p2, TIMESTAMP '" + ttlPastTS + "', $p3, $p4)",
				Params: []history.Value{history.Int64Value(2), history.NullValue(), history.StringValue("clear"), TTLBigBytes('n')},
			},
			{
				SQL:    "INSERT INTO " + TTLTenantTable + " (id, row_exp, col_exp, note, big) VALUES ($p1, TIMESTAMP '" + ttlFutureTS + "', TIMESTAMP '" + ttlFutureTS + "', $p2, $p3)",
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
		PlanTTLOp(TTLOpPauseBackground, "", 0, "", ""),
		PlanTTLOp(TTLOpRowDelete, "", id, pastTS, ""),
		PlanTTLOp(TTLOpResumeBackground, "", 0, "", ""),
	}
}
