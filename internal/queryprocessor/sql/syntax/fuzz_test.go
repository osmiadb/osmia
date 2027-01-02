package syntax

import (
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

var expectedParseReasons = reasons.NewTable(reasons.Cases[bool]{
	SqlSyntax:             true,
	InvalidRequest:        true,
	InvalidValue:          true,
	TxConflict:            false,
	LeaderUnavailable:     false,
	IssuerKeysUnavailable: false,
	CommitResultUnknown:   false,
	QueryKilled:           false,
	AssertionFailed:       false,
	ReceiptInvalid:        false,
	WatermarkInvalid:      false,
	IdempotencyKeyReused:  false,
	CheckViolation:        false,
	NotNullViolation:      false,
	ReferenceViolation:    false,
	DependentsExist:       false,
	JobInProgress:         false,
	InvalidState:          false,
	TenantNotDrained:      false,
	TenantFenced:          false,
	UniqueViolation:       false,
	NamedEventExists:      false,
	ObjectAlreadyExists:   false,
	ObjectNotFound:        false,
	TypeMismatch:          false,
	TenantMismatch:        false,
	ValueOutOfRange:       false,
	DivisionByZero:        false,
	BufferFull:            false,
	TenantQuotaExceeded:   false,
	DiskFull:              false,
	TxTooLarge:            false,
	SnapshotExpired:       false,
	SizeLimitExceeded:     false,
	ServerBusy:            false,
	DeadlineExceeded:      false,
	Cancelled:             false,
	PermissionDenied:      false,
	Unauthenticated:       false,
	Unimplemented:         false,
	Internal:              false,
})

// FuzzParse checks that Parse returns a tree or an error for any text, and
// never panics. An error is one of the errors of a statement, and its
// position is in the statement. For a statement that parses, ScanParamNames
// finds the parameters that Parse finds.
func FuzzParse(f *testing.F) {
	for _, sql := range []string{
		"SELECT a, t.*, count(*) AS n FROM s.t AS t, unnest(t.tags) AS u WHERE a BETWEEN $p1 AND 2 GROUP BY a HAVING n > 1 ORDER BY a DESC LIMIT 10",
		"WITH x AS (SELECT 1) SELECT * FROM x UNION ALL SELECT 2",
		"SELECT CASE WHEN x = 0 THEN 0 ELSE 10 / x END, CAST(a AS Nullable(DECIMAL(12, 2))), ARRAY[1][1], doc->'a'->>'b'",
		"SELECT a IN (SELECT b FROM u), EXISTS (SELECT 1), a NOT LIKE 'x%' ESCAPE '!', a IS NOT DISTINCT FROM b",
		"SELECT STRUCT(1 AS id, MAP['a' => ARRAY[1.5e0]] AS m), STRUCT($p1, NULL), MAP[], UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'",
		"SELECT t.project.(id, name AS title, owner.(id, name)) FROM unnest($p1) AS t(id task_id, title STRING)",
		"CREATE TYPE IF NOT EXISTS billing.amount AS DECIMAL(12, 2)",
		"CREATE TENANT TYPE IF NOT EXISTS account.customer_id AS UUID",
		"DROP TYPE IF EXISTS billing.amount CASCADE",
		"CREATE TABLE plans (id plan_id, SHARED, PRIMARY KEY (id), LINK parent (id) TO plans)",
		"CREATE TABLE orders (id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO customers ENFORCED)",
		"ACK ON billing.worker $receipt",
		"DEFER ON billing.worker $receipt DELAY 30s REASON 'rate limited'",
		"CROSS TENANT SELECT * FROM billing.invoices",
		"CROSS TENANT EXCLUDING FENCED SELECT * FROM billing.invoices",
		"CREATE CONSUMER w ON s START AT EARLIEST SET max_deliver = 5",
		"REDRIVE FROM dead_letters(billing.worker) AS d WHERE d._redrive_count = 0 LIMIT 10",
		"INSERT INTO dead_letters(billing.worker) (invoice_id, _dead_letter_reason) VALUES ($invoice_id, 'MAX_DELIVER') RETURNING _event_id",
		"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' SET roles = ARRAY['app']",
		"CREATE TABLE sessions (id UUID, expires_at TIMESTAMP, PRIMARY KEY (id)) SET ttl = expires_at",
		"CANCEL ON orders.payment_timers RECEIPT $receipt",
		"CANCEL ON orders.payment_timers NAMED 'order:123:expire'",
		"INSERT INTO t (a, b) VALUES (1, 'x'), ($p1, X'00') ON CONFLICT (a) DO UPDATE SET b = excluded.b WHERE t.a > 0 RETURNING *",
		"INSERT INTO t (a) SELECT u.a FROM unnest($rows) AS u(a INT64) ON CONFLICT (a) DO NOTHING ON ROW ERROR SKIP RETURNING a",
		"START JOB INSERT INTO t (id, n) SELECT * FROM u ON CONFLICT DO NOTHING",
		"START JOB UPDATE t SET a = a + 1 WHERE b IS NULL",
		"DELETE FROM dead_letters(w) WHERE t < NOW() - 1d RETURNING id;",
		"REDRIVE FROM dead_letters(s.w) WHERE _ordering_key = $p1 AND _dead_lettered_at > $p2 LIMIT 10;",
		"CREATE TABLE IF NOT EXISTS t (id UUID DEFAULT uuidv7(), n INT64 AUTO_INCREMENT, c STRING AS (b->>'c') STORED, TENANT KEY (c), CONSTRAINT pk PRIMARY KEY (id), UNIQUE (n), CHECK (n >= 0))",
		"DROP TABLE IF EXISTS s.t CASCADE",
		"TRUNCATE TABLE s.t",
		"PURGE TENANT;",
		"PURGE TENANT FORCE;",
		"FENCE TENANT REPLACE $fence_id;",
		"FENCE TENANT FORCE",
		"UNFENCE TENANT FORCE;",
		"EXPLAIN SET AUTO_INCREMENT ON billing.invoices (id) = 1050",
		"EXPLAIN UPDATE t SET a = $p1 WHERE b = $p2",
		"CREATE EVENT IF NOT EXISTS billing.order_paid (ws_id billing.ws_id, amount DECIMAL(12, 2), CHECK (amount >= 0)) TENANT KEY (ws_id) SET max_age = 30d, max_bytes_per_tenant = 256MiB",
		"EMIT INTO billing.order_paid (order_id, amount, _headers) VALUES (1, 2.50, MAP['trace' => 'abc']) RETURNING _event_id, _seq, _emitted_at, _headers, _caused_by",
		"EMIT INTO billing.order_paid (order_id, amount) SELECT o.id, o.amount FROM billing.orders AS o ORDER BY o.id",
		"EMIT INTO billing.order_paid (order_id, amount) WITH s AS (SELECT 1, 2) SELECT * FROM s ON ROW ERROR SKIP",
		"EMIT INTO billing.order_paid (order_id) (SELECT u.id FROM unnest($p1) AS u(id)) ON ROW ERROR SKIP RETURNING _event_id",
		"ALTER EVENT billing.order_paid SET max_age = NULL, max_bytes = 10MiB",
		"ALTER EVENT billing.order_paid ADD COLUMN note Nullable(STRING)",
		"DROP EVENT IF EXISTS billing.order_paid",
		"TRUNCATE EVENT billing.order_paid",
		"GRANT SELECT, EMIT, TRUNCATE ON EVENT billing.order_paid TO app_role",
		"REVOKE SELECT ON EVENT billing.order_paid FROM app_role",
		"CREATE STREAM IF NOT EXISTS s.e SET max_age = 7d, max_bytes = NULL, n = -1",
		"CREATE STREAM IF NOT EXISTS billing.invoice_paid (id invoice_id, amount DECIMAL(12, 2), CHECK (amount >= 0)) SET max_age = 7d",
		"ALTER STREAM billing.invoice_paid ADD COLUMN note Nullable(STRING)",
		"ALTER STREAM e SET max_bytes = 1.5GiB",
		"START JOB ALTER TABLE s.t ALTER COLUMN c ADD FIELD a.b Nullable(Struct(x INT64))",
		"ALTER TABLE t ADD CONSTRAINT u CHECK (a > 0)",
		"SELECT date_trunc('hour', at) AS h, count(*) FILTER (WHERE n > 0) FROM f GROUP BY h FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'",
		"SELECT id FROM t WHERE OPTIONAL (status = $status) ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN id DESC END",
		"UPDATE t SET OPTIONAL name = $name WHERE id = $id",
		"DROP STREAM IF EXISTS e CASCADE",
		"TRUNCATE STREAM e",
		"EMIT INTO e (p) VALUES (CAST($p3 AS BYTES)) ORDERING KEY 'k' HEADERS MAP['a' => $p2, 'b' => 'c'] VISIBLE AFTER 1h NAMED 'n' ON CONFLICT IGNORE RETURNING _receipt",
		"EMIT INTO e (p) VALUES (p) VISIBLE AT $p1 FROM t, unnest(t.a) AS u WHERE b ORDER BY c DESC RETURNING *",
		"EMIT INTO e (id, amount) VALUES ($p1, 1) ORDERING KEY 'k' HEADERS MAP['a' => 'b'] VISIBLE AFTER 1h NAMED 'n' ON CONFLICT IGNORE RETURNING _event_id",
		"EMIT ASYNC INTO shop.card_refresh (shop, customer, version) VALUES (h.shop, h.customer, $version) FROM shop.card_holders AS h RETURNING _event_id",
		"CREATE TOKEN ISSUER i (a = 'b')",
		"-- c\nSELECT /* a /* b */ c */ 'it''s', \"q\"\"n\", 1.5e-3, .5",
		"SELECT 1; SELECT 2",
		"SELECT ((((-NOT f(a[1]))))",
	} {
		f.Add(sql)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		parsed, err := Parse(sql)
		if err == nil {
			if parsed.Statement == nil || parsed.Params < 0 {
				t.Fatalf("Parse(%q) returned no statement", sql)
			}
			if got := ScanParamNames(sql); !slices.Equal(got, parsed.ParamNames) {
				t.Fatalf("ScanParamNames(%q) = %q, want the names of the parameters that Parse finds, %q", sql, got, parsed.ParamNames)
			}
			return
		}
		if !expectedParseReasons.Get(err.Reason()) {
			t.Fatalf("Parse(%q) failed with %s", sql, err.Reason().Reason())
		}
		if off, ok := err.Offset(); ok && (off < 0 || off > len(sql)) {
			t.Fatalf("Parse(%q) failed at %d, outside the statement of %d bytes", sql, off, len(sql))
		}
		if err.Error() == "" {
			t.Fatalf("Parse(%q) failed with no message", sql)
		}
	})
}

// FuzzStatementShape verifies that StatementShape and NormalizeAuditDDL never
// panic, stay valid UTF-8 within MaxNormalizedSQLBytes, and never echo invalid
// sha256 values or string literals containing osmia_tok_.
func FuzzStatementShape(f *testing.F) {
	validHex := strings.Repeat("0123456789abcdef", 4)
	for _, sql := range []string{
		"SELECT a FROM t WHERE b = 'osmia_tok_SECRETVALUE' AND c = 42",
		"CREATE TOKEN app SET role = 'r', sha256 = '" + validHex + "'",
		"CREATE TOKEN bad SET role = 'r', sha256 = 'osmia_tok_SECRETVALUE'",
		"ALTER TOKEN bad SET sha256 = 'INVALIDHEX'",
		"CREATE TOKEN ISSUER i FOR 'https://example.com' SET jwks_url = 'https://example.com/k'",
		"FENCE TENANT REPLACE 'osmia_tok_SECRETVALUE'",
		"DROP OUTBOX TO TENANT public.org 'tenant-id' ON public.s",
		`SELECT "` + strings.Repeat("あ", 1600) + `" FROM t`,
		"/* osmia_tok_SECRETVALUE */ GRANT SELECT ON TABLE public.t TO r",
	} {
		f.Add(sql)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		p, err := Parse(sql)
		if err != nil {
			return
		}
		shape := StatementShape(p).IdentName()
		if len(shape) > MaxNormalizedSQLBytes || !utf8.ValidString(shape) {
			t.Fatalf("StatementShape(%q) invalid: len=%d utf8=%v", sql, len(shape), utf8.ValidString(shape))
		}
		if len(shape) < MaxNormalizedSQLBytes {
			if toks, ok := lexTokens(shape); ok {
				for _, tk := range toks {
					if isLiteralToken(tk.kind) {
						t.Fatalf("StatementShape(%q) left literal token %v (%q) in %q", sql, tk.kind, tk.text, shape)
					}
				}
			}
			identText := nonLiteralText(sql)
			Walk(p.Statement, func(n Node) WalkAction {
				var raw string
				switch x := n.(type) {
				case *Literal:
					if x.Kind == LiteralString || x.Kind == LiteralBytes {
						raw = x.Text.Raw()
					}
				case *TypedLiteral:
					raw = x.Text.Raw()
				}
				if raw != "" && raw != "?" {
					if strings.Contains(raw, "osmia_tok_") && !strings.Contains(identText, "osmia_tok_") && strings.Contains(shape, "osmia_tok_") {
						t.Fatalf("StatementShape(%q) leaked osmia_tok_ from literal into %q", sql, shape)
					}
					if len(raw) >= 4 && !strings.Contains(identText, raw) && strings.Contains(shape, raw) {
						t.Fatalf("StatementShape(%q) leaked literal %q into %q", sql, raw, shape)
					}
				}
				return WalkContinue
			})
		}
		ddl := NormalizeAuditDDL(p).IdentName()
		if len(ddl) > MaxNormalizedSQLBytes || !utf8.ValidString(ddl) {
			t.Fatalf("NormalizeAuditDDL(%q) invalid: len=%d utf8=%v", sql, len(ddl), utf8.ValidString(ddl))
		}
		if ct, ok := p.Statement.(*CreateToken); ok {
			for _, s := range ct.Settings {
				if s != nil && s.Name != nil && strings.EqualFold(s.Name.Name, "sha256") {
					if lit, isLit := s.Value.(*Literal); isLit && lit.Kind == LiteralString && !isValidSHA256Hex(lit.Text.Raw()) && lit.Text.Raw() != "" && lit.Text.Raw() != "?" {
						if strings.Contains(ddl, "'"+lit.Text.Raw()+"'") {
							t.Fatalf("NormalizeAuditDDL(%q) echoed invalid sha256 literal %q in %q", sql, lit.Text.Raw(), ddl)
						}
					}
				}
			}
		}
		if at, ok := p.Statement.(*AlterToken); ok {
			for _, s := range at.Settings {
				if s != nil && s.Name != nil && strings.EqualFold(s.Name.Name, "sha256") {
					if lit, isLit := s.Value.(*Literal); isLit && lit.Kind == LiteralString && !isValidSHA256Hex(lit.Text.Raw()) && lit.Text.Raw() != "" && lit.Text.Raw() != "?" {
						if strings.Contains(ddl, "'"+lit.Text.Raw()+"'") {
							t.Fatalf("NormalizeAuditDDL(%q) echoed invalid sha256 literal %q in %q", sql, lit.Text.Raw(), ddl)
						}
					}
				}
			}
		}
	})
}

func nonLiteralText(sql string) string {
	toks, ok := lexTokens(sql)
	if !ok {
		return ""
	}
	var b strings.Builder
	for _, tk := range toks {
		if isLiteralToken(tk.kind) {
			continue
		}
		b.WriteByte(' ')
		b.WriteString(tk.text)
	}
	return b.String()
}
