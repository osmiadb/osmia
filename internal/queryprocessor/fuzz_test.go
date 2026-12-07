package queryprocessor

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type fuzzHarness struct {
	cancel    context.CancelFunc
	log       *mem.Log
	machine   *statemachine.Machine
	run       *journaltest.Run
	proc      *Processor
	seededLSN logentry.LSN
}

func newFuzzHarness(tb testing.TB) *fuzzHarness {
	tb.Helper()
	clk := clock.NewVirtual(&fixedClock{t0})
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
		Tables: kv.Options{Clock: clk},
	})
	if err != nil {
		tb.Fatalf("open state machine: %v", err)
	}
	log := mem.New()
	ctx, cancel := context.WithCancel(context.Background())
	run := journaltest.Start(ctx, log, m)

	proc, err := startOn(ctx, log, m.Views(), clk, nil)
	if err != nil {
		cancel()
		_ = run.Stop()
		_ = m.Close()
		_ = log.Close()
		tb.Fatalf("start processor: %v", err)
	}

	h := &fuzzHarness{
		cancel:  cancel,
		log:     log,
		machine: m,
		run:     run,
		proc:    proc,
	}

	// Seed schema: standard tenanted table with UNIQUE, CHECK, bitmap INDEX,
	// generated column, JSON, Array/Struct/Map, and REF; target table for REF;
	// Append-Only table with TIME INDEX; shared table; and a stream for EMIT.
	ddl := []Step{
		step("CREATE TABLE orgs (tn STRING, id INT64, name STRING, TENANT KEY (tn), PRIMARY KEY (id))"),
		step("CREATE TABLE items (" +
			"tn STRING, " +
			"id INT64, " +
			"code STRING, " +
			"score INT64, " +
			"doc JSON, " +
			"tags Array(STRING), " +
			"meta Struct(city STRING, rank Nullable(INT64)), " +
			"attrs Map(STRING, STRING), " +
			"org Nullable(REF(orgs)), " +
			"city STRING AS (meta.city) STORED, " +
			"TENANT KEY (tn), " +
			"PRIMARY KEY (id), " +
			"UNIQUE (code), " +
			"CHECK (score >= 0), " +
			"INDEX (city), " +
			"INDEX (tags))"),
		step("CREATE APPEND ONLY TABLE events_log (" +
			"tn STRING, " +
			"at TIMESTAMP, " +
			"level STRING, " +
			"amount INT64, " +
			"TENANT KEY (tn), " +
			"TIME INDEX (at), " +
			"INDEX (level))"),
		step("CREATE TABLE shared_kv (k STRING, v Nullable(INT64), PRIMARY KEY (k))"),
		step("CREATE STREAM alerts"),
	}
	if _, err := proc.ExecuteTx(ctx, tenant.ID{}, ddl, nil, nil); err != nil {
		h.close(tb)
		tb.Fatalf("seed DDL failed: %v", err)
	}

	t1, err := tenant.Parse("t1", "tenant")
	if err != nil {
		h.close(tb)
		tb.Fatal(err)
	}
	t2, err := tenant.Parse("t2", "tenant")
	if err != nil {
		h.close(tb)
		tb.Fatal(err)
	}

	if _, err := proc.ExecuteTx(ctx, t1, []Step{
		step("INSERT INTO orgs (tn, id, name) VALUES ('t1', 1, 'acme')"),
		step("INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES " +
			"('t1', 1, 'c1', 10, '{\"a\":1,\"b\":\"hi\",\"arr\":[10,20]}', ARRAY['x','y'], STRUCT('Tokyo', 1), MAP['k' => 'v'], 1), " +
			"('t1', 2, 'c2', 20, '{\"a\":2,\"nested\":{\"flag\":true}}', ARRAY['y','z'], STRUCT('Osaka', NULL), MAP[], NULL)"),
		step("INSERT INTO events_log (tn, at, level, amount) VALUES " +
			"('t1', TIMESTAMP '2026-12-01T09:00:00Z', 'info', 5), " +
			"('t1', TIMESTAMP '2026-12-01T09:01:00Z', 'warn', 15)"),
	}, nil, nil); err != nil {
		h.close(tb)
		tb.Fatalf("seed t1 data failed: %v", err)
	}

	if _, err := proc.ExecuteTx(ctx, t2, []Step{
		step("INSERT INTO orgs (tn, id, name) VALUES ('t2', 2, 'beta')"),
		step("INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES " +
			"('t2', 10, 'c10', 30, '{\"a\":3}', ARRAY['z'], STRUCT('Kyoto', 3), MAP['role' => 'admin'], 2)"),
		step("INSERT INTO events_log (tn, at, level, amount) VALUES " +
			"('t2', TIMESTAMP '2026-12-01T09:02:00Z', 'error', 25)"),
	}, nil, nil); err != nil {
		h.close(tb)
		tb.Fatalf("seed t2 data failed: %v", err)
	}

	if _, err := proc.ExecuteTx(ctx, tenant.ID{}, []Step{
		step("INSERT INTO shared_kv (k, v) VALUES ('alpha', 10), ('beta', NULL)"),
	}, nil, nil); err != nil {
		h.close(tb)
		tb.Fatalf("seed shared_kv failed: %v", err)
	}

	h.seededLSN = log.CommittedLSN()
	return h
}

func (h *fuzzHarness) close(tb testing.TB) {
	tb.Helper()
	h.cancel()
	if err := h.run.Stop(); !errors.Is(err, context.Canceled) {
		tb.Errorf("stop journal run: %v", err)
	}
	if err := h.machine.Close(); err != nil {
		tb.Errorf("close state machine: %v", err)
	}
	if err := h.log.Close(); err != nil {
		tb.Errorf("close log: %v", err)
	}
}

// decodeFuzzParams deterministically decodes raw bytes into valid typed SQL
// parameter values matching the server's input validation contract.
func decodeFuzzParams(raw []byte) []types.Value {
	if len(raw) == 0 {
		return nil
	}
	const maxParams = 6
	var out []types.Value
	for len(raw) > 0 && len(out) < maxParams {
		tag := raw[0]
		raw = raw[1:]
		switch tag % 16 {
		case 0:
			out = append(out, types.Null())
		case 1:
			b := false
			if len(raw) > 0 {
				b = raw[0]&1 != 0
				raw = raw[1:]
			}
			out = append(out, types.BoolValue(b))
		case 2:
			v, rest := readUint64Prefix(raw)
			raw = rest
			out = append(out, types.Int64Value(int64(v)))
		case 3:
			v, rest := readUint64Prefix(raw)
			raw = rest
			out = append(out, types.Uint64Value(v))
		case 4:
			v, rest := readUint64Prefix(raw)
			raw = rest
			fl := math.Float64frombits(v)
			if math.IsNaN(fl) || math.IsInf(fl, 0) {
				fl = 0
			}
			out = append(out, types.Float64Value(fl))
		case 5:
			v, rest := readUint64Prefix(raw)
			raw = rest
			scale := int(v % 6)
			if d, ok := decimal.FromUnscaled(0, v%(1_000_000_000), scale); ok {
				out = append(out, types.DecimalValue(d))
			} else {
				out = append(out, types.Int64Value(0))
			}
		case 6:
			s, rest := readShortBytes(raw)
			raw = rest
			out = append(out, types.StringValue(strings.ToValidUTF8(string(s), "")))
		case 7:
			s, rest := readShortBytes(raw)
			raw = rest
			out = append(out, types.BytesValue(string(s)))
		case 8:
			var u uuid.UUID
			n := copy(u[:], raw)
			raw = raw[n:]
			out = append(out, types.UUIDValue(u))
		case 9:
			v, rest := readUint64Prefix(raw)
			raw = rest
			micros := int64(v%2_000_000_000_000_000) - 1_000_000_000_000_000
			if ts, ok := timeval.TimestampFromMicros(micros); ok {
				out = append(out, types.TimestampValue(ts))
			} else {
				out = append(out, types.Null())
			}
		case 10:
			v, rest := readUint64Prefix(raw)
			raw = rest
			days := int64(v%100_000) - 50_000
			if d, ok := timeval.DateFromDays(days); ok {
				out = append(out, types.DateValue(d))
			} else {
				out = append(out, types.Null())
			}
		case 11:
			v, rest := readUint64Prefix(raw)
			raw = rest
			micros := int64(v%2_000_000_000_000) - 1_000_000_000_000
			if iv, ok := timeval.IntervalFromMicros(micros); ok {
				out = append(out, types.IntervalValue(iv))
			} else {
				out = append(out, types.Null())
			}
		case 12:
			s, rest := readShortBytes(raw)
			raw = rest
			if parsed, err := jsonvalue.Parse(string(s)); err == nil {
				out = append(out, types.JSONValue(parsed))
			} else {
				out = append(out, types.JSONValue(`{"k":1}`))
			}
		case 13:
			s, rest := readShortBytes(raw)
			raw = rest
			elem := strings.ToValidUTF8(string(s), "")
			out = append(out, types.ArrayValue([]types.Value{types.StringValue(elem)}))
		case 14:
			s, rest := readShortBytes(raw)
			raw = rest
			v, rest := readUint64Prefix(rest)
			raw = rest
			out = append(out, types.StructValue([]types.Value{
				types.StringValue(strings.ToValidUTF8(string(s), "")),
				types.Int64Value(int64(v)),
			}))
		case 15:
			k, rest := readShortBytes(raw)
			v, rest := readShortBytes(rest)
			raw = rest
			mv, err := types.MapValue(
				[]types.Value{types.StringValue(strings.ToValidUTF8(string(k), ""))},
				[]types.Value{types.StringValue(strings.ToValidUTF8(string(v), ""))},
			)
			if err == nil {
				out = append(out, mv)
			} else {
				out = append(out, types.Null())
			}
		}
	}
	return out
}

func readUint64Prefix(b []byte) (uint64, []byte) {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b[:8]), b[8:]
	}
	var buf [8]byte
	copy(buf[:], b)
	return binary.BigEndian.Uint64(buf[:]), nil
}

func readShortBytes(b []byte) ([]byte, []byte) {
	if len(b) == 0 {
		return nil, nil
	}
	n := int(b[0] % 16)
	b = b[1:]
	if n > len(b) {
		n = len(b)
	}
	return b[:n], b[n:]
}

type fuzzRowsSink struct {
	count int
}

func (*fuzzRowsSink) Columns([]exec.Column) error { return nil }
func (s *fuzzRowsSink) Row([]types.Value) error {
	s.count++
	return nil
}

func assertNoInternalError(t *testing.T, op, sql string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%s(%q) returned non-*dberr.Error %T: %v", op, sql, err, err)
	}
	if e.Reason() == reasons.Internal {
		t.Fatalf("%s(%q) returned INTERNAL error: %v", op, sql, err)
	}
}

func FuzzExecuteAndQuerySQL(f *testing.F) {
	seeds := []struct {
		sql       string
		tenant    string
		params    []byte
		pageSize  uint32
		pageToken string
	}{
		// Queries: paths, subqueries, aggregates, EXPLAIN, JSON paths, casts, bitmap indexes, pagination.
		{"SELECT id, code, city, org.name AS org_name, doc->'a', doc->>'b', attrs['k'], tags[1] FROM items ORDER BY id", "t1", nil, 1, ""},
		{"SELECT id, score FROM items WHERE city = 'Tokyo' AND has(tags, 'x') ORDER BY id", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE has_any(tags, ARRAY['x', 'z']) AND NOT has_all(tags, ARRAY['w']) ORDER BY id DESC", "t1", nil, 1, ""},
		{"SELECT city, count(*), sum(score), min(score), max(score) FROM items GROUP BY city HAVING count(*) >= 1 ORDER BY city", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE id IN (SELECT id FROM orgs) OR EXISTS (SELECT 1 FROM shared_kv WHERE v IS NOT NULL)", "t1", nil, 0, ""},
		{"WITH x AS (SELECT id, score FROM items WHERE score > ?) SELECT id, CAST(score AS STRING) FROM x ORDER BY id", "t1", []byte{2, 0, 0, 0, 0, 0, 0, 0, 5}, 2, ""},
		{"SELECT id FROM items UNION ALL SELECT id FROM orgs", "t1", nil, 0, ""},
		{"SELECT * FROM items, unnest(items.tags) AS u ORDER BY id", "t1", nil, 0, ""},
		{"SELECT tn, id, city FROM items ORDER BY id", "", nil, 2, ""},
		{"SELECT at, level, amount FROM events_log WHERE at >= TIMESTAMP '2026-12-01T00:00:00Z' ORDER BY at DESC", "t1", nil, 1, ""},
		{"SELECT * FROM alerts ORDER BY seq", "t1", nil, 1, ""},
		{"SELECT * FROM system.tables ORDER BY name", "", nil, 2, ""},
		{"EXPLAIN SELECT id, city FROM items WHERE city = ? ORDER BY id", "t1", []byte{6, 5, 'T', 'o', 'k', 'y', 'o'}, 1, ""},
		{"SELECT k, coalesce(v, 0) + 1 FROM shared_kv ORDER BY k", "", nil, 0, ""},
		{"SELECT CASE WHEN score > 15 THEN score / 2 ELSE score * 2 END, CAST(doc->>'a' AS Nullable(INT64)) FROM items", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE code LIKE 'c%' ESCAPE '!' AND score BETWEEN 5 AND 25 AND meta.rank IS DISTINCT FROM NULL", "t1", nil, 0, ""},

		// DML and DDL: INSERT, UPSERT (ON CONFLICT), UPDATE, DELETE, EMIT, ALTER TABLE, TRUNCATE, PURGE.
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES ('t1', 3, 'c3', 50, '{}', ARRAY['a'], STRUCT('Nagoya', 2), MAP['m' => 'n'], 1) RETURNING id, city", "t1", nil, 0, ""},
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES ('t1', 1, 'c1', 99, '{}', ARRAY[], STRUCT('Sapporo', NULL), MAP[], NULL) ON CONFLICT (id) DO UPDATE SET score = excluded.score", "t1", nil, 0, ""},
		{"UPDATE items SET score = score + 1, meta = STRUCT('Kobe', 5) WHERE id = 1 RETURNING id, city", "t1", nil, 0, ""},
		{"DELETE FROM items WHERE id = 2 RETURNING id", "t1", nil, 0, ""},
		{"INSERT INTO events_log (tn, at, level, amount) VALUES ('t1', TIMESTAMP '2026-12-01T10:00:00Z', 'info', 99)", "t1", nil, 0, ""},
		{"ALTER TABLE shared_kv ADD COLUMN extra Nullable(STRING)", "", nil, 0, ""},
		{"TRUNCATE TABLE shared_kv", "", nil, 0, ""},
		{"PURGE TENANT 't1'", "t1", nil, 0, ""},
		{"EMIT INTO alerts TYPE 'ping' PAYLOAD CAST(? AS BYTES) RETURNING receipt", "t1", []byte{7, 2, 'o', 'k'}, 0, ""},

		// Adversarial / boundary SQL and malformed tokens.
		{"SELECT 1 / 0", "", nil, 0, ""},
		{"SELECT CAST('not-a-num' AS INT64)", "", nil, 0, ""},
		{"SELECT CAST(9223372036854775807 AS INT64) + 1", "", nil, 0, ""},
		{"SELECT id FROM items ORDER BY id", "t1", nil, 1, "not-a-valid-token"},
		{"SELECT * FROM no_such_table", "t1", nil, 0, ""},
		{"SELECT ? + ?", "t1", []byte{2, 0, 0, 0, 0, 0, 0, 0, 1, 6, 1, 'x'}, 0, ""},
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES ('t1', 4, 'c4', -1, '{}', ARRAY[], STRUCT('Tokyo', NULL), MAP[], NULL)", "t1", nil, 0, ""},
		{"UPDATE events_log SET amount = 1", "t1", nil, 0, ""},
		{"DELETE FROM events_log", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE id = ?", "bad tenant!", []byte{2, 0, 0, 0, 0, 0, 0, 0, 1}, 0, ""},
	}
	for _, s := range seeds {
		f.Add(s.sql, s.tenant, s.params, s.pageSize, s.pageToken)
	}

	h := newFuzzHarness(f)
	f.Cleanup(func() {
		if h != nil {
			h.close(f)
			h = nil
		}
	})

	f.Fuzz(func(t *testing.T, sql, tenantStr string, paramBytes []byte, pageSize uint32, pageToken string) {
		var tn tenant.ID
		if tenantStr != "" {
			parsed, err := tenant.Parse(tenantStr, "the field tenant of the request")
			if err != nil {
				assertNoInternalError(t, "tenant.Parse", sql, err)
				// Still exercise SQL execution under a valid tenant when tenantStr is malformed.
				if len(tenantStr)%2 == 0 {
					tn, _ = tenant.Parse("t1", "tenant")
				}
			} else {
				tn = parsed
			}
		}

		params := decodeFuzzParams(paramBytes)
		// Cap pageSize to keep memory bounded while still exercising 0 and positive sizes.
		if pageSize > 1000 {
			pageSize = (pageSize % 100) + 1
		}

		// 1. Run Query / QueryPage.
		var sink fuzzRowsSink
		var qErr error
		var pageToks exec.PageTokens
		if pageSize > 0 {
			pageToks, qErr = h.proc.QueryPage(t.Context(), tn, sql, params, pageSize, pageToken, &sink)
		} else {
			qErr = h.proc.Query(t.Context(), tn, sql, params, &sink)
		}
		assertNoInternalError(t, "Query", sql, qErr)

		// Follow an emitted next_page_token once to exercise live token round-trip.
		if qErr == nil && pageSize > 0 && pageToks.Next != "" {
			var nextSink fuzzRowsSink
			_, nextErr := h.proc.QueryPage(t.Context(), tn, sql, params, pageSize, pageToks.Next, &nextSink)
			assertNoInternalError(t, "QueryPage(next)", sql, nextErr)
		}

		// 2. Run ExecuteTx.
		txStep := Step{
			SQL:       sql,
			Params:    params,
			PageSize:  pageSize,
			PageToken: pageToken,
		}
		_, txErr := h.proc.ExecuteTx(t.Context(), tn, []Step{txStep}, nil, nil)
		assertNoInternalError(t, "ExecuteTx", sql, txErr)

		// If ExecuteTx committed any state change, rebuild the harness so every
		// fuzz input runs against the identical seeded state.
		if h.log.CommittedLSN() != h.seededLSN {
			h.close(t)
			h = newFuzzHarness(t)
		}
	})
}
