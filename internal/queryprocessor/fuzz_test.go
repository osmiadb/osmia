package queryprocessor

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type fuzzHarness struct {
	cancel    context.CancelFunc
	log       *mem.Log
	machine   *statemachine.Machine
	run       *journaltest.Run
	proc      *Processor
	seededLSN logentry.LSN
}

// newFuzzHarness returns a harness on the clock clk, whose State Machine runs
// its background work on the executor ex. Each harness starts from the same
// seeded state.
func newFuzzHarness(tb testing.TB, clk clock.Clock, ex *background.Executor) *fuzzHarness {
	tb.Helper()
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{
		Tables: kv.Options{Clock: clk, Executor: ex},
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
			"org_id Nullable(INT64), " +
			"city STRING AS (meta.city) STORED, " +
			"TENANT KEY (tn), " +
			"PRIMARY KEY (id), " +
			"UNIQUE (code), " +
			"CHECK (score >= 0), " +
			"INDEX (city), " +
			"INDEX (tags), " +
			"LINK org (org_id) TO orgs)"),
		step("CREATE TABLE ledger (" +
			"tn STRING, " +
			"id INT64, " +
			"amt DECIMAL(12, 2), " +
			"ratio FLOAT64, " +
			"span INTERVAL, " +
			"org_id Nullable(INT64), " +
			"TENANT KEY (tn), " +
			"PRIMARY KEY (id), " +
			"INDEX (amt), " +
			"INDEX (ratio), " +
			"LINK org (org_id) TO orgs)"),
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
		step("CREATE CONSUMER alerts_worker ON alerts"),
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
		step("INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org_id) VALUES " +
			"('t1', 1, 'c1', 10, '{\"a\":1,\"b\":\"hi\",\"arr\":[10,20]}', ARRAY['x','y'], STRUCT('Tokyo', 1), MAP['k' => 'v'], 1), " +
			"('t1', 2, 'c2', 20, '{\"a\":2,\"nested\":{\"flag\":true}}', ARRAY['y','z'], STRUCT('Osaka', NULL), MAP[], NULL), " +
			"('t1', 5, 'c5', 10, '{\"a\":5,\"b\":\"bye\"}', ARRAY['x'], STRUCT('Tokyo', 2), MAP['k' => 'w'], 1)"),
		step("INSERT INTO ledger (tn, id, amt, ratio, span, org_id) VALUES " +
			"('t1', 1, -12.50, -0.0e0, INTERVAL '-1 hour', 1), " +
			"('t1', 2, 0.00, 0.0e0, INTERVAL '0 seconds', NULL), " +
			"('t1', 3, 12.50, 1.5e0, INTERVAL '30 minutes', 1)"),
		step("INSERT INTO events_log (tn, at, level, amount) VALUES " +
			"('t1', TIMESTAMP '2026-12-01T09:00:00Z', 'info', 5), " +
			"('t1', TIMESTAMP '2026-12-01T09:01:00Z', 'warn', 15), " +
			"('t1', TIMESTAMP '2026-12-01T09:01:00Z', 'error', 25)"),
		step("EMIT INTO alerts TYPE 'a1' PAYLOAD X'01'"),
		step("EMIT INTO alerts TYPE 'a2' PAYLOAD X'02'"),
		step("EMIT INTO alerts TYPE 'sched1' PAYLOAD X'03' VISIBLE AFTER INTERVAL '1 hour'"),
		step("EMIT INTO alerts TYPE 'sched2' PAYLOAD X'04' VISIBLE AFTER INTERVAL '2 hours'"),
	}, nil, nil); err != nil {
		h.close(tb)
		tb.Fatalf("seed t1 data failed: %v", err)
	}

	if _, err := proc.ExecuteTx(ctx, t2, []Step{
		step("INSERT INTO orgs (tn, id, name) VALUES ('t2', 2, 'beta')"),
		step("INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org_id) VALUES " +
			"('t2', 10, 'c10', 30, '{\"a\":3}', ARRAY['z'], STRUCT('Kyoto', 3), MAP['role' => 'admin'], 2)"),
		step("INSERT INTO ledger (tn, id, amt, ratio, span, org_id) VALUES " +
			"('t2', 10, 42.00, 2.5e0, INTERVAL '10 minutes', 2)"),
		step("INSERT INTO events_log (tn, at, level, amount) VALUES " +
			"('t2', TIMESTAMP '2026-12-01T09:02:00Z', 'error', 25)"),
		step("EMIT INTO alerts TYPE 'b1' PAYLOAD X'10'"),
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
	columns []exec.Column
	rows    [][]types.Value
}

func (s *fuzzRowsSink) Columns(cols []exec.Column) error {
	s.columns = slices.Clone(cols)
	return nil
}

func (s *fuzzRowsSink) Row(values []types.Value) error {
	s.rows = append(s.rows, slices.Clone(values))
	return nil
}

func assertNoInternalError(t testing.TB, op, sql string, err error) {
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

func errorReason(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

func isTxLimitError(err error) bool {
	r := errorReason(err)
	return r == reasons.SizeLimitExceeded || r == reasons.TxTooLarge
}

func columnsEqual(a, b []exec.Column) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !a[i].Type.Identical(b[i].Type) {
			return false
		}
	}
	return true
}

func rowEqual(a, b []types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Kind() != b[i].Kind() || !types.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func rowsEqual(a, b [][]types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !rowEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

func rowsMultisetEqual(a, b [][]types.Value) bool {
	if len(a) != len(b) {
		return false
	}
	type bucketEntry struct {
		row   []types.Value
		count int
	}
	seed := maphash.MakeSeed()
	hashRow := func(row []types.Value) uint64 {
		var h maphash.Hash
		h.SetSeed(seed)
		for _, v := range row {
			types.WriteHash(&h, v)
		}
		return h.Sum64()
	}
	buckets := make(map[uint64][]bucketEntry, len(a))
	for _, row := range a {
		k := hashRow(row)
		entries := buckets[k]
		matched := false
		for i := range entries {
			if rowEqual(entries[i].row, row) {
				entries[i].count++
				matched = true
				break
			}
		}
		if !matched {
			buckets[k] = append(entries, bucketEntry{row: row, count: 1})
		}
	}
	for _, row := range b {
		k := hashRow(row)
		entries := buckets[k]
		matched := false
		for i := range entries {
			if entries[i].count > 0 && rowEqual(entries[i].row, row) {
				entries[i].count--
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

type fuzzSQLMeta struct {
	hasVolatileCall       bool
	mayReadStream         bool
	readsLiveSysView      bool
	readsUnorderedSysView bool
}

func inspectFuzzSQL(sql string) fuzzSQLMeta {
	var meta fuzzSQLMeta
	var prevIdent string
	prevDot := false
	n := len(sql)
	for i := 0; i < n; {
		c := sql[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			i++
		case c == '-' && i+1 < n && sql[i+1] == '-':
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && sql[i+1] == '*':
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if sql[i] == '/' && i+1 < n && sql[i+1] == '*' {
					depth++
					i += 2
				} else if sql[i] == '*' && i+1 < n && sql[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
		case c == '\'':
			i++
			for i < n {
				if sql[i] == '\'' {
					i++
					if i < n && sql[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			prevIdent = ""
			prevDot = false
		case c == '"':
			i++
			start := i
			for i < n {
				if sql[i] == '"' {
					if i+1 < n && sql[i+1] == '"' {
						i += 2
						continue
					}
					break
				}
				i++
			}
			ident := strings.ToLower(sql[start:i])
			if i < n {
				i++
			}
			recordFuzzIdent(&meta, ident, prevIdent, prevDot, false)
			prevIdent = ident
			prevDot = false
		case c == '.':
			prevDot = true
			i++
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_':
			start := i
			for i < n && ((sql[i] >= 'a' && sql[i] <= 'z') || (sql[i] >= 'A' && sql[i] <= 'Z') || (sql[i] >= '0' && sql[i] <= '9') || sql[i] == '_') {
				i++
			}
			ident := strings.ToLower(sql[start:i])
			j := i
			for j < n && (sql[j] == ' ' || sql[j] == '\t' || sql[j] == '\n' || sql[j] == '\r') {
				j++
			}
			isCall := j < n && sql[j] == '('
			recordFuzzIdent(&meta, ident, prevIdent, prevDot, isCall)
			prevIdent = ident
			prevDot = false
		default:
			prevIdent = ""
			prevDot = false
			i++
		}
	}
	return meta
}

func recordFuzzIdent(meta *fuzzSQLMeta, ident, prevIdent string, prevDot, isCall bool) {
	if isCall {
		switch ident {
		case "now", "uuidv4", "uuidv7":
			meta.hasVolatileCall = true
		}
	}
	switch ident {
	case "alerts", "scheduled_events", "dead_letters":
		meta.mayReadStream = true
	}
	if prevDot && prevIdent == "system" {
		switch ident {
		case "queries", "statement_stats", "jobs", "inflight", "transactions", "query_stats", "metrics_history", "node_metrics":
			meta.readsLiveSysView = true
		case "table_tenants":
			meta.readsUnorderedSysView = true
		}
	}
}

const maxFuzzPageSteps = 64

func verifyPaginationWalk(
	t *testing.T,
	h *fuzzHarness,
	tn tenant.ID,
	sql string,
	params []types.Value,
	pageSize uint32,
	page0 *fuzzRowsSink,
	page0Toks exec.PageTokens,
	unpag *fuzzRowsSink,
) {
	t.Helper()
	if page0Toks.Prev != "" {
		t.Fatalf("QueryPage(%q, pageSize=%d, token=\"\") returned non-empty prev_page_token %q", sql, pageSize, page0Toks.Prev)
	}
	if len(page0.rows) > int(pageSize) {
		t.Fatalf("QueryPage(%q, pageSize=%d) returned %d rows (> pageSize)", sql, pageSize, len(page0.rows))
	}

	fwdRows := append([][]types.Value(nil), page0.rows...)
	lastPageRows := page0.rows
	lastPrev := page0Toks.Prev
	curNext := page0Toks.Next

	steps := 1
	for curNext != "" && steps < maxFuzzPageSteps {
		var pSink fuzzRowsSink
		pToks, err := h.proc.QueryPage(t.Context(), tn, sql, params, pageSize, curNext, &pSink)
		assertNoInternalError(t, "QueryPage(next)", sql, err)
		if err != nil {
			// A deferred SELECT-list expression can fail on a later page;
			// unpaginated Query must then also fail (non-INTERNAL).
			if unpag == nil {
				var uSink fuzzRowsSink
				uErr := h.proc.Query(t.Context(), tn, sql, params, &uSink)
				assertNoInternalError(t, "Query(unpaginated after page err)", sql, uErr)
				if uErr == nil {
					t.Fatalf("QueryPage(%q, pageSize=%d) failed on page %d (%v), but unpaginated Query succeeded", sql, pageSize, steps, err)
				}
			} else {
				t.Fatalf("QueryPage(%q, pageSize=%d) failed on page %d (%v), but unpaginated Query succeeded", sql, pageSize, steps, err)
			}
			return
		}
		if !columnsEqual(page0.columns, pSink.columns) {
			t.Fatalf("QueryPage(%q, pageSize=%d) page %d columns differ from page 0", sql, pageSize, steps)
		}
		if len(pSink.rows) > int(pageSize) {
			t.Fatalf("QueryPage(%q, pageSize=%d) page %d returned %d rows (> pageSize)", sql, pageSize, steps, len(pSink.rows))
		}
		if pToks.Prev == "" {
			t.Fatalf("QueryPage(%q, pageSize=%d) page %d returned empty prev_page_token after next_page_token", sql, pageSize, steps)
		}
		if pToks.Next == curNext {
			t.Fatalf("QueryPage(%q, pageSize=%d) page %d made no progress (repeated next_page_token)", sql, pageSize, steps)
		}
		fwdRows = append(fwdRows, pSink.rows...)
		lastPageRows = pSink.rows
		lastPrev = pToks.Prev
		curNext = pToks.Next
		steps++
	}
	if curNext != "" {
		return
	}

	// Compare completed forward walk against unpaginated Query (pageSize == 0).
	if unpag == nil {
		var uSink fuzzRowsSink
		uErr := h.proc.Query(t.Context(), tn, sql, params, &uSink)
		assertNoInternalError(t, "Query(unpaginated)", sql, uErr)
		if uErr != nil {
			if !isTxLimitError(uErr) {
				t.Fatalf("QueryPage(%q, pageSize=%d) walked %d rows, but unpaginated Query failed: %v", sql, pageSize, len(fwdRows), uErr)
			}
		} else {
			if !columnsEqual(page0.columns, uSink.columns) {
				t.Fatalf("QueryPage(%q, pageSize=%d) columns differ from unpaginated Query", sql, pageSize)
			}
			if !rowsMultisetEqual(fwdRows, uSink.rows) {
				t.Fatalf("QueryPage(%q, pageSize=%d) walked %d rows != unpaginated Query %d rows", sql, pageSize, len(fwdRows), len(uSink.rows))
			}
		}
	} else {
		if !columnsEqual(page0.columns, unpag.columns) {
			t.Fatalf("QueryPage(%q, pageSize=%d) columns differ from unpaginated Query", sql, pageSize)
		}
		if !rowsMultisetEqual(fwdRows, unpag.rows) {
			t.Fatalf("QueryPage(%q, pageSize=%d) walked %d rows != unpaginated Query %d rows", sql, pageSize, len(fwdRows), len(unpag.rows))
		}
	}

	// Compare forward walk in exact order against a single-page paginated QueryPage.
	if steps > 1 {
		var fullSink fuzzRowsSink
		fullSize := uint32(len(fwdRows) + 1)
		fullToks, fullErr := h.proc.QueryPage(t.Context(), tn, sql, params, fullSize, "", &fullSink)
		assertNoInternalError(t, "QueryPage(full)", sql, fullErr)
		if fullErr != nil {
			if !isTxLimitError(fullErr) {
				t.Fatalf("QueryPage(%q, pageSize=%d) full-page check failed: %v", sql, fullSize, fullErr)
			}
		} else {
			if fullToks.Next != "" || fullToks.Prev != "" {
				t.Fatalf("QueryPage(%q, pageSize=%d) full-page check returned non-empty tokens next=%q prev=%q", sql, fullSize, fullToks.Next, fullToks.Prev)
			}
			if !columnsEqual(page0.columns, fullSink.columns) {
				t.Fatalf("QueryPage(%q, pageSize=%d) full-page columns differ from page 0", sql, fullSize)
			}
			if !rowsEqual(fwdRows, fullSink.rows) {
				t.Fatalf("QueryPage(%q, pageSize=%d) forward walk (%d rows) != single-page paginated result (%d rows)", sql, pageSize, len(fwdRows), len(fullSink.rows))
			}
		}
	}

	// Walk backward via prev_page_token from the final page and assert exact order match.
	bwdPages := [][][]types.Value{lastPageRows}
	curPrev := lastPrev
	bwdSteps := 1
	for curPrev != "" && bwdSteps < maxFuzzPageSteps {
		var bSink fuzzRowsSink
		bToks, err := h.proc.QueryPage(t.Context(), tn, sql, params, pageSize, curPrev, &bSink)
		assertNoInternalError(t, "QueryPage(prev)", sql, err)
		if err != nil {
			t.Fatalf("QueryPage(%q, pageSize=%d) backward step %d failed: %v", sql, pageSize, bwdSteps, err)
		}
		if !columnsEqual(page0.columns, bSink.columns) {
			t.Fatalf("QueryPage(%q, pageSize=%d) backward step %d columns differ from page 0", sql, pageSize, bwdSteps)
		}
		if len(bSink.rows) > int(pageSize) {
			t.Fatalf("QueryPage(%q, pageSize=%d) backward step %d returned %d rows (> pageSize)", sql, pageSize, bwdSteps, len(bSink.rows))
		}
		if bToks.Next == "" {
			t.Fatalf("QueryPage(%q, pageSize=%d) backward step %d returned empty next_page_token", sql, pageSize, bwdSteps)
		}
		if bToks.Prev == curPrev {
			t.Fatalf("QueryPage(%q, pageSize=%d) backward step %d made no progress (repeated prev_page_token)", sql, pageSize, bwdSteps)
		}
		bwdPages = append(bwdPages, bSink.rows)
		curPrev = bToks.Prev
		bwdSteps++
	}
	if curPrev != "" {
		return
	}
	bwdRows := make([][]types.Value, 0, len(fwdRows))
	for i := len(bwdPages) - 1; i >= 0; i-- {
		bwdRows = append(bwdRows, bwdPages[i]...)
	}
	if !rowsEqual(bwdRows, fwdRows) {
		t.Fatalf("QueryPage(%q, pageSize=%d) backward walk (%d rows) != forward walk (%d rows)", sql, pageSize, len(bwdRows), len(fwdRows))
	}
}

func FuzzExecuteAndQuerySQL(f *testing.F) {
	testport.SetSmallThresholds(true)
	f.Cleanup(func() { testport.SetSmallThresholds(false) })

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
		{"SELECT id, city FROM items ORDER BY city DESC", "t1", nil, 1, ""},
		{"SELECT id, org.name FROM items WHERE city = 'Tokyo' ORDER BY score DESC", "t1", nil, 1, ""},
		{"SELECT id FROM items WHERE has_any(tags, ARRAY['x', 'z']) AND NOT has_all(tags, ARRAY['w']) ORDER BY id DESC", "t1", nil, 1, ""},
		{"SELECT city, count(*), sum(score), min(score), max(score) FROM items GROUP BY city HAVING count(*) >= 1 ORDER BY city", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE id IN (SELECT id FROM orgs) OR EXISTS (SELECT 1 FROM shared_kv WHERE v IS NOT NULL)", "t1", nil, 0, ""},
		{"WITH x AS (SELECT id, score FROM items WHERE score > ?) SELECT id, CAST(score AS STRING) FROM x ORDER BY id", "t1", []byte{2, 0, 0, 0, 0, 0, 0, 0, 5}, 2, ""},
		{"SELECT id FROM items UNION ALL SELECT id FROM orgs", "t1", nil, 0, ""},
		{"SELECT * FROM items, unnest(items.tags) AS u ORDER BY id", "t1", nil, 0, ""},
		{"SELECT tn, id, city FROM items ORDER BY id", "", nil, 2, ""},
		{"SELECT id, amt, ratio, span, org.name AS org_name FROM ledger ORDER BY ratio, id", "t1", nil, 1, ""},
		{"SELECT id, amt FROM ledger WHERE ratio = -0.0e0 ORDER BY amt DESC", "t1", nil, 1, ""},
		{"SELECT at, level, amount FROM events_log WHERE at >= TIMESTAMP '2026-12-01T00:00:00Z' ORDER BY at DESC", "t1", nil, 1, ""},
		{"SELECT seq, type FROM alerts ORDER BY seq", "t1", nil, 1, ""},
		{"SELECT seq, type FROM alerts ORDER BY seq DESC", "t1", nil, 1, ""},
		{"SELECT seq, type, visible_at FROM scheduled_events(alerts) ORDER BY visible_at", "t1", nil, 1, ""},
		{"SELECT seq, type FROM scheduled_events(alerts) WHERE tenant = 't1' ORDER BY seq", "", nil, 1, ""},
		{"SELECT * FROM system.tables ORDER BY name", "", nil, 2, ""},
		{"SELECT * FROM system.streams ORDER BY name", "", nil, 0, ""},
		{"SELECT * FROM system.table_tenants ORDER BY table_name, tenant", "t1", nil, 0, ""},
		{"SELECT * FROM system.consumers", "", nil, 0, ""},
		{"EXPLAIN SELECT id, city FROM items WHERE city = ? ORDER BY id", "t1", []byte{6, 5, 'T', 'o', 'k', 'y', 'o'}, 1, ""},
		{"SELECT k, coalesce(v, 0) + 1 FROM shared_kv ORDER BY k", "", nil, 0, ""},
		{"SELECT CASE WHEN score > 15 THEN score / 2 ELSE score * 2 END, CAST(doc->>'a' AS Nullable(INT64)) FROM items", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE code LIKE 'c%' ESCAPE '!' AND score BETWEEN 5 AND 25 AND meta.rank IS DISTINCT FROM NULL", "t1", nil, 0, ""},
		{"SELECT NOW(), uuidv4(), uuidv7()", "t1", nil, 0, ""},
		{"SELECT last_insert_value(items.id)", "t1", nil, 0, ""},

		// DML and DDL: INSERT, UPSERT (ON CONFLICT), UPDATE, DELETE, EMIT, ALTER TABLE, TRUNCATE, PURGE.
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org_id) VALUES ('t1', 3, 'c3', 50, '{}', ARRAY['a'], STRUCT('Nagoya', 2), MAP['m' => 'n'], 1) RETURNING id, city", "t1", nil, 0, ""},
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org_id) VALUES ('t1', 1, 'c1', 99, '{}', ARRAY[], STRUCT('Sapporo', NULL), MAP[], NULL) ON CONFLICT (id) DO UPDATE SET score = excluded.score", "t1", nil, 0, ""},
		{"INSERT INTO ledger (tn, id, amt, ratio, span, org_id) VALUES ('t1', 1, 99.95, -0.0e0, INTERVAL '5 minutes', 1) ON CONFLICT (id) DO UPDATE SET amt = excluded.amt, ratio = excluded.ratio RETURNING id, amt, org.name", "t1", nil, 0, ""},
		{"UPDATE items SET score = score + 1, meta = STRUCT('Kobe', 5) WHERE id = 1 RETURNING id, city", "t1", nil, 0, ""},
		{"DELETE FROM items WHERE id = 2 RETURNING id", "t1", nil, 0, ""},
		{"INSERT INTO events_log (tn, at, level, amount) VALUES ('t1', TIMESTAMP '2026-12-01T10:00:00Z', 'info', 99)", "t1", nil, 0, ""},
		{"ALTER TABLE shared_kv ADD COLUMN extra Nullable(STRING)", "", nil, 0, ""},
		{"TRUNCATE TABLE shared_kv", "", nil, 0, ""},
		{"PURGE TENANT 't1'", "t1", nil, 0, ""},
		{"EMIT INTO alerts TYPE 'ping' PAYLOAD CAST(? AS BYTES) RETURNING receipt", "t1", []byte{7, 2, 'o', 'k'}, 0, ""},

		// Adversarial / boundary SQL and malformed tokens.
		{"SELECT 1 / 0", "", nil, 0, ""},
		{"SELECT id, 1 / (id - 2) FROM items ORDER BY id", "t1", nil, 1, ""},
		{"SELECT CAST('not-a-num' AS INT64)", "", nil, 0, ""},
		{"SELECT CAST(9223372036854775807 AS INT64) + 1", "", nil, 0, ""},
		{"SELECT id FROM items ORDER BY id", "t1", nil, 1, "not-a-valid-token"},
		{"SELECT id FROM items ORDER BY id", "t1", nil, 0, "token-without-page-size"},
		{"SELECT * FROM no_such_table", "t1", nil, 0, ""},
		{"SELECT ? + ?", "t1", []byte{2, 0, 0, 0, 0, 0, 0, 0, 1, 6, 1, 'x'}, 0, ""},
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org_id) VALUES ('t1', 4, 'c4', -1, '{}', ARRAY[], STRUCT('Tokyo', NULL), MAP[], NULL)", "t1", nil, 0, ""},
		{"UPDATE events_log SET amount = 1", "t1", nil, 0, ""},
		{"DELETE FROM events_log", "t1", nil, 0, ""},
		{"SELECT id FROM items WHERE id = ?", "bad tenant!", []byte{2, 0, 0, 0, 0, 0, 0, 0, 1}, 0, ""},
	}
	for _, s := range seeds {
		f.Add(s.sql, s.tenant, s.params, s.pageSize, s.pageToken)
	}

	// The harness outlives the input that rebuilds it, so its executor
	// belongs to the fuzz target.
	clk := clock.NewVirtual(&fixedClock{t0})
	ex := backgroundtest.New(f, clk)
	h := newFuzzHarness(f, clk, ex)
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
		_, hasTenant := tn.Get()

		params := decodeFuzzParams(paramBytes)
		// Cap pageSize to keep memory bounded while still exercising 0 and positive sizes.
		if pageSize > 1000 {
			pageSize = (pageSize % 100) + 1
		}

		// Classify SQL once up front so the differential oracle knows whether
		// Query and ExecuteTx share identical semantics for this statement.
		var (
			isQueryClass bool
			isExplain    bool
			hasOrderBy   bool
		)
		if parsed, perr := syntax.Parse(sql); perr == nil {
			isQueryClass = parsed.Statement.Kind().Class().Sends(statements.RpcQuery)
			_, isExplain = parsed.Statement.(*syntax.Explain)
			if q, ok := parsed.Statement.(*syntax.Query); ok && (len(q.OrderBy) > 0 || q.OrderSwitch != nil) {
				hasOrderBy = true
			}
		}
		meta := inspectFuzzSQL(sql)

		// 1. Run Query / QueryPage with the exact pagination parameters sent to ExecuteTx.
		var qSink fuzzRowsSink
		var qErr error
		var pageToks exec.PageTokens
		if pageSize > 0 || pageToken != "" {
			pageToks, qErr = h.proc.QueryPage(t.Context(), tn, sql, params, pageSize, pageToken, &qSink)
		} else {
			qErr = h.proc.Query(t.Context(), tn, sql, params, &qSink)
		}
		assertNoInternalError(t, "Query", sql, qErr)
		if qErr == nil && !isQueryClass {
			t.Fatalf("Query(%q) succeeded on non-query statement class", sql)
		}

		// 2. Run ExecuteTx with the identical SQL, tenant, params, and pagination.
		txStep := Step{
			SQL:       sql,
			Params:    params,
			PageSize:  pageSize,
			PageToken: pageToken,
		}
		txRes, txErr := h.proc.ExecuteTx(t.Context(), tn, []Step{txStep}, nil, nil)
		assertNoInternalError(t, "ExecuteTx", sql, txErr)

		mutated := h.log.CommittedLSN() != h.seededLSN

		// 3. Differential oracle on read-only deterministic queries.
		if !mutated && isQueryClass && !meta.hasVolatileCall {
			// 3a. Query/QueryPage vs ExecuteTx parity (same pageSize and pageToken).
			// Without a tenant ID, Query reads streams across all tenants while
			// ExecuteTx reads Shard 0 only, so skip stream comparisons when untenant.
			if hasTenant || !meta.mayReadStream {
				switch {
				case qErr != nil && txErr == nil:
					t.Fatalf("Query(%q, pageSize=%d) failed (%v), but ExecuteTx succeeded", sql, pageSize, qErr)
				case qErr == nil && txErr != nil:
					allowed := isTxLimitError(txErr) || (!hasTenant && errorReason(txErr) == reasons.InvalidRequest)
					if !allowed {
						t.Fatalf("Query(%q, pageSize=%d) succeeded, but ExecuteTx failed with %v", sql, pageSize, txErr)
					}
				case qErr != nil && txErr != nil:
					allowedDiff := isTxLimitError(txErr) || (!hasTenant && errorReason(txErr) == reasons.InvalidRequest)
					if !allowedDiff && errorReason(qErr) != errorReason(txErr) {
						t.Fatalf("Query(%q, pageSize=%d) error reason %v != ExecuteTx error reason %v", sql, pageSize, errorReason(qErr), errorReason(txErr))
					}
				default:
					if len(txRes) != 1 {
						t.Fatalf("ExecuteTx(%q) returned %d step results, want 1", sql, len(txRes))
					}
					gotTx := txRes[0]
					if !columnsEqual(qSink.columns, gotTx.Columns) {
						t.Fatalf("Query(%q, pageSize=%d) columns differ from ExecuteTx", sql, pageSize)
					}
					if !meta.readsLiveSysView {
						if meta.readsUnorderedSysView && !hasOrderBy {
							if !rowsMultisetEqual(qSink.rows, gotTx.Rows) {
								t.Fatalf("Query(%q, pageSize=%d) rows (%d) != ExecuteTx rows (%d)", sql, pageSize, len(qSink.rows), len(gotTx.Rows))
							}
						} else if !rowsEqual(qSink.rows, gotTx.Rows) {
							t.Fatalf("Query(%q, pageSize=%d) rows (%d) != ExecuteTx rows (%d)", sql, pageSize, len(qSink.rows), len(gotTx.Rows))
						}
						if pageToks.Next != gotTx.NextPageToken || pageToks.Prev != gotTx.PrevPageToken {
							t.Fatalf("QueryPage(%q, pageSize=%d) tokens (%q, %q) != ExecuteTx tokens (%q, %q)", sql, pageSize, pageToks.Next, pageToks.Prev, gotTx.NextPageToken, gotTx.PrevPageToken)
						}
					}
				}
			}

			// 3b. Forward and backward pagination walk consistency against unpaginated Query.
			if qErr == nil && !isExplain && !meta.readsLiveSysView {
				switch {
				case pageSize > 0 && pageToken == "":
					verifyPaginationWalk(t, h, tn, sql, params, pageSize, &qSink, pageToks, nil)
					if len(qSink.rows) > 1 && pageToks.Next == "" && pageSize > 1 {
						var p1Sink fuzzRowsSink
						p1Toks, p1Err := h.proc.QueryPage(t.Context(), tn, sql, params, 1, "", &p1Sink)
						assertNoInternalError(t, "QueryPage(pageSize=1)", sql, p1Err)
						if p1Err != nil {
							t.Fatalf("QueryPage(%q, pageSize=%d) succeeded, but pageSize=1 failed: %v", sql, pageSize, p1Err)
						}
						verifyPaginationWalk(t, h, tn, sql, params, 1, &p1Sink, p1Toks, nil)
					}
				case pageSize == 0 && pageToken == "" && len(qSink.rows) >= 2:
					var p1Sink fuzzRowsSink
					p1Toks, p1Err := h.proc.QueryPage(t.Context(), tn, sql, params, 1, "", &p1Sink)
					assertNoInternalError(t, "QueryPage(probe pageSize=1)", sql, p1Err)
					if p1Err == nil {
						verifyPaginationWalk(t, h, tn, sql, params, 1, &p1Sink, p1Toks, &qSink)
					}
				case pageSize > 0 && pageToken != "" && pageToks.Next != "":
					var nextSink fuzzRowsSink
					_, nextErr := h.proc.QueryPage(t.Context(), tn, sql, params, pageSize, pageToks.Next, &nextSink)
					assertNoInternalError(t, "QueryPage(next)", sql, nextErr)
				}
			}
		}

		// If ExecuteTx committed any state change, rebuild the harness so every
		// fuzz input runs against the identical seeded state.
		if mutated {
			h.close(t)
			h = newFuzzHarness(t, clk, ex)
		}
	})
}

// cowShardSnap holds the cleanly closed CoW *vfs.Mem image and committed LSN
// of one shard (or the 1-shard reference node) after seeding. Cloning a full
// 10-shard + ref cluster takes microseconds via (*vfs.Mem).Clone() without
// re-running DDL or seed transactions.
type cowShardSnap struct {
	id  string
	dir string
	fs  *vfs.Mem
	lsn logentry.LSN
}

type cowMultiFuzzBase struct {
	shards    []cowShardSnap
	ref       cowShardSnap
	tenants   []string
	placement shardmap.Map
	// ex runs the background work of the State Machines of the base and of
	// each clone. It belongs to the fuzz target, which the clones that the
	// inputs make outlive.
	ex *background.Executor
}

type cowShardNode struct {
	inst   *instrumentedShard
	cancel context.CancelFunc
}

type cowMultiFuzzCluster struct {
	clk      *fixedClock
	router   *multiRouter
	query    *Processor
	ref      *cowShardNode
	nodes    []*cowShardNode
	catalogs *catalog.Versions
	tenants  []string
	mutated  bool
}

func openCowShardNode(tb testing.TB, ex *background.Executor, id, dir string, memFS *vfs.Mem, baseLSN logentry.LSN, clk clock.Clock, catalogs *catalog.Versions) *cowShardNode {
	tb.Helper()
	machine, err := openStateMachine(memFS, dir, clock.Real{}, ex)
	if err != nil {
		tb.Fatalf("open state machine %s: %v", id, err)
	}
	log := &recordingLog{Log: mem.New()}
	if baseLSN > 0 {
		// Fast-forward mem.Log's checkpointed LSN to match the already-applied
		// CoW state machine image so Run does not replay old entries.
		for range baseLSN {
			if _, err := log.Log.Append(context.Background(), nil); err != nil {
				_ = machine.Close()
				_ = log.Close()
				tb.Fatalf("fast-forward log %s: %v", id, err)
			}
		}
		if err := log.Checkpointed(baseLSN); err != nil {
			_ = machine.Close()
			_ = log.Close()
			tb.Fatalf("checkpoint log %s at %d: %v", id, baseLSN, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	run := journaltest.Start(ctx, log, machine)
	views := machine.Views()
	state := stateViews{views}
	highest, err := HighestObjectID(state)
	if err != nil {
		cancel()
		_ = run.Stop()
		_ = machine.Close()
		_ = log.Close()
		tb.Fatalf("HighestObjectID %s: %v", id, err)
	}
	adj := adjudicator.Start(adjudicator.Config{
		Journal:    log,
		Closed:     journal.ErrClosed,
		Clock:      clk,
		LeaderTime: views.LeaderTime(),
		Floor:      log.CommittedLSN(),
		ObjectIDs:  highest,
		ReadChunk:  ReadChunk(state),
		ReadRange:  readRange(state),
	})
	proc, err := Start(ctx, Config{
		Storage:     state,
		Journal:     log,
		Adjudicator: &columnarAlterAdjudicator{Adjudicator: &testAdjudicator{Adjudicator: adj}, views: views},
		Clock:       clk,
		Catalogs:    catalogs,
	})
	if err != nil {
		cancel()
		_ = run.Stop()
		_ = machine.Close()
		_ = log.Close()
		tb.Fatalf("Start %s: %v", id, err)
	}
	sh := &instrumentedShard{
		id:      id,
		log:     log,
		machine: machine,
		run:     run,
		adj:     adj,
		proc:    proc,
		clock:   clk,
	}
	sh.inFlightMax.Store(maxInProgress)
	return &cowShardNode{inst: sh, cancel: cancel}
}

func (n *cowShardNode) close(tb testing.TB) {
	tb.Helper()
	n.cancel()
	if err := n.inst.run.Stop(); !errors.Is(err, context.Canceled) {
		tb.Errorf("stop cow shard %s: %v", n.inst.id, err)
	}
	if err := n.inst.machine.Close(); err != nil {
		tb.Errorf("close cow shard %s machine: %v", n.inst.id, err)
	}
	if err := n.inst.log.Close(); err != nil {
		tb.Errorf("close cow shard %s log: %v", n.inst.id, err)
	}
}

func newCowMultiFuzzBase(tb testing.TB) *cowMultiFuzzBase {
	tb.Helper()
	ex := backgroundtest.New(tb, clock.Real{})
	clk := &fixedClock{t0}
	placement := shardmap.Default()
	byShard := tenantsAcrossAllDataShards(placement, 1)
	sids := shardmap.DefaultDataShardIDs()
	tenants := make([]string, len(sids))
	for i, sid := range sids {
		tenants[i] = byShard[sid][0]
	}

	allIDs := append([]string{shardmap.MetaID, shardmap.GlobalID}, sids...)
	fsByID := make(map[string]*vfs.Mem, len(allIDs))
	nodes := make([]*cowShardNode, len(allIDs))
	byID := make(map[string]*instrumentedShard, len(allIDs))
	catalogs := catalog.NewVersions()
	for i, id := range allIDs {
		memFS := vfs.NewMem()
		fsByID[id] = memFS
		var cat *catalog.Versions
		if id == shardmap.MetaID {
			cat = catalogs
		}
		n := openCowShardNode(tb, ex, id, "state_"+id, memFS, 0, clk, cat)
		nodes[i] = n
		byID[id] = n.inst
	}
	refFS := vfs.NewMem()
	refNode := openCowShardNode(tb, ex, "ref", "state_ref", refFS, 0, clk, nil)

	dataShards := make([]*instrumentedShard, len(sids))
	for i, id := range sids {
		dataShards[i] = byID[id]
	}
	router := &multiRouter{
		meta:       byID[shardmap.MetaID],
		global:     byID[shardmap.GlobalID],
		dataShards: dataShards,
		byID:       byID,
		placement:  placement,
	}
	qProc, err := Start(context.Background(), Config{
		Storage:     instrumentedStorage{byID[shardmap.MetaID]},
		Journal:     byID[shardmap.MetaID].log,
		Adjudicator: &testAdjudicator{Adjudicator: byID[shardmap.MetaID].adj},
		Clock:       clk,
		Router:      router,
		Catalogs:    catalogs,
	})
	if err != nil {
		tb.Fatalf("start cow multi query processor: %v", err)
	}
	cluster := &cowMultiFuzzCluster{
		clk:      clk,
		router:   router,
		query:    qProc,
		ref:      refNode,
		nodes:    nodes,
		catalogs: catalogs,
		tenants:  tenants,
	}

	// Seed 3-Store schema across meta, all shards, and ref.
	if err := cluster.ddl(tb,
		step("CREATE TABLE f_orgs (id INT64, name STRING, tier INT64, PRIMARY KEY (id), INDEX (tier))"),
		step("CREATE TABLE f_items (id INT64, code Nullable(STRING), score Nullable(INT64), amt Nullable(DECIMAL(10, 2)), city Nullable(STRING), tags Array(STRING), g Nullable(INT64) AS (CASE WHEN score IS NULL THEN NULL ELSE score * 2 END) STORED, org_id Nullable(INT64), PRIMARY KEY (id), UNIQUE (code), INDEX (score), INDEX (city), INDEX (tags), LINK org (org_id) TO f_orgs)"),
		step("CREATE TABLE f_t_orgs (tn STRING, id INT64, name STRING, TENANT KEY (tn), PRIMARY KEY (id))"),
		step("CREATE TABLE f_t_items (tn STRING, id INT64, code Nullable(STRING), score Nullable(INT64), city Nullable(STRING), org_id Nullable(INT64), TENANT KEY (tn), PRIMARY KEY (id), UNIQUE (code), INDEX (score), INDEX (city), LINK org (org_id) TO f_t_orgs)"),
		step("CREATE APPEND ONLY TABLE f_ao (at TIMESTAMP, k INT64, s Nullable(STRING), TIME INDEX (at), INDEX (k), INDEX (s))"),
		step("CREATE APPEND ONLY TABLE f_t_ao (tn STRING, at TIMESTAMP, k INT64, s Nullable(STRING), TENANT KEY (tn), TIME INDEX (at), INDEX (k), INDEX (s))"),
		step("CREATE STREAM f_stream"),
		step("CREATE CONSUMER f_worker ON f_stream"),
	); err != nil {
		tb.Fatalf("seed cow multi DDL: %v", err)
	}
	if err := cluster.execShared(tb,
		step("INSERT INTO f_orgs (id, name, tier) VALUES (1, 'alpha', 1), (2, 'beta', 2)"),
		step("INSERT INTO f_items (id, code, score, amt, city, tags, org_id) VALUES (1, 'c1', 10, 1.50, 'Tokyo', ARRAY['x','y'], 1), (2, 'c2', 20, -0.50, 'Osaka', ARRAY['y'], 2), (3, NULL, NULL, NULL, NULL, ARRAY[], NULL)"),
		step("INSERT INTO f_ao (at, k, s) VALUES (TIMESTAMP '2026-03-01T00:00:00Z', 1, 'a'), (TIMESTAMP '2026-03-01T00:00:00Z', 2, 'b'), (TIMESTAMP '2026-03-02T00:00:00Z', 3, NULL)"),
		step("EMIT INTO f_stream TYPE 's_now' PAYLOAD X'01'"),
		step("EMIT INTO f_stream TYPE 's_sched' PAYLOAD X'02' VISIBLE AFTER INTERVAL '1 hour' NAMED 'f_sh_1'"),
	); err != nil {
		tb.Fatalf("seed cow multi shared data: %v", err)
	}
	for i, tn := range tenants[:4] {
		if err := cluster.execTenant(tb, tn,
			step(fmt.Sprintf("INSERT INTO f_t_orgs (tn, id, name) VALUES ('%s', 1, 'o_%d')", tn, i+1)),
			step(fmt.Sprintf("INSERT INTO f_t_items (tn, id, code, score, city, org_id) VALUES ('%s', 1, 'tc1', %d, 'Tokyo', 1), ('%s', 2, 'tc2', %d, 'Osaka', NULL)", tn, (i+1)*10, tn, (i+1)*10+5)),
			step(fmt.Sprintf("INSERT INTO f_t_ao (tn, at, k, s) VALUES ('%s', TIMESTAMP '2026-03-01T00:00:00Z', %d, 'v%d')", tn, i+1, i+1)),
			step(fmt.Sprintf("EMIT INTO f_stream TYPE 'tn_ev_%d' PAYLOAD X'03'", i+1)),
		); err != nil {
			tb.Fatalf("seed cow multi tenant %s: %v", tn, err)
		}
	}

	// Capture clean post-close CoW *vfs.Mem snapshots and LSNs.
	snaps := make([]cowShardSnap, len(nodes))
	for i, n := range nodes {
		lsn := n.inst.log.CommittedLSN()
		<-n.inst.machine.Views().Wait(lsn)
		snaps[i] = cowShardSnap{
			id:  n.inst.id,
			dir: "state_" + n.inst.id,
			fs:  fsByID[n.inst.id],
			lsn: lsn,
		}
	}
	refLSN := refNode.inst.log.CommittedLSN()
	<-refNode.inst.machine.Views().Wait(refLSN)
	refSnap := cowShardSnap{id: "ref", dir: "state_ref", fs: refFS, lsn: refLSN}

	cluster.close(tb)
	return &cowMultiFuzzBase{
		shards:    snaps,
		ref:       refSnap,
		tenants:   tenants,
		placement: placement,
		ex:        ex,
	}
}

func (b *cowMultiFuzzBase) clone(tb testing.TB) *cowMultiFuzzCluster {
	tb.Helper()
	clk := &fixedClock{t0}
	catalogs := catalog.NewVersions()
	nodes := make([]*cowShardNode, len(b.shards))
	byID := make(map[string]*instrumentedShard, len(b.shards))
	for i, sn := range b.shards {
		var cat *catalog.Versions
		if sn.id == shardmap.MetaID {
			cat = catalogs
		}
		n := openCowShardNode(tb, b.ex, sn.id, sn.dir, sn.fs.Clone(), sn.lsn, clk, cat)
		nodes[i] = n
		byID[sn.id] = n.inst
	}
	refNode := openCowShardNode(tb, b.ex, b.ref.id, b.ref.dir, b.ref.fs.Clone(), b.ref.lsn, clk, nil)
	sids := shardmap.DefaultDataShardIDs()
	dataShards := make([]*instrumentedShard, len(sids))
	for i, id := range sids {
		dataShards[i] = byID[id]
	}
	router := &multiRouter{
		meta:       byID[shardmap.MetaID],
		global:     byID[shardmap.GlobalID],
		dataShards: dataShards,
		byID:       byID,
		placement:  b.placement,
	}
	qProc, err := Start(context.Background(), Config{
		Storage:     instrumentedStorage{byID[shardmap.MetaID]},
		Journal:     byID[shardmap.MetaID].log,
		Adjudicator: &testAdjudicator{Adjudicator: byID[shardmap.MetaID].adj},
		Clock:       clk,
		Router:      router,
		Catalogs:    catalogs,
	})
	if err != nil {
		tb.Fatalf("start cloned cow multi query processor: %v", err)
	}
	return &cowMultiFuzzCluster{
		clk:      clk,
		router:   router,
		query:    qProc,
		ref:      refNode,
		nodes:    nodes,
		catalogs: catalogs,
		tenants:  b.tenants,
	}
}

func (c *cowMultiFuzzCluster) close(tb testing.TB) {
	tb.Helper()
	for _, n := range c.nodes {
		n.close(tb)
	}
	c.ref.close(tb)
}

func (c *cowMultiFuzzCluster) ddl(tb testing.TB, steps ...Step) error {
	tb.Helper()
	_, mErr := c.query.ExecuteTx(context.Background(), tenant.ID{}, steps, nil, nil)
	assertNoInternalError(tb, "multi DDL", steps[0].SQL, mErr)
	_, rErr := c.ref.inst.proc.ExecuteTx(context.Background(), tenant.ID{}, steps, nil, nil)
	assertNoInternalError(tb, "ref DDL", steps[0].SQL, rErr)
	if (mErr == nil) != (rErr == nil) || errorReason(mErr) != errorReason(rErr) {
		tb.Fatalf("DDL %q parity mismatch: multi=%v ref=%v", steps[0].SQL, mErr, rErr)
	}
	if mErr != nil {
		return mErr
	}
	c.mutated = true
	meta := c.router.meta
	metaLSN := meta.log.CommittedLSN()
	<-meta.machine.Views().Wait(metaLSN)
	ent, err := logentry.DecodeEntry(metaLSN, meta.log.entries[len(meta.log.entries)-1])
	if err != nil {
		tb.Fatalf("decode meta DDL entry %d: %v", metaLSN, err)
	}
	var writes []commitrequest.Range
	for _, m := range ent.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDelete:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDeleteRange:
			writes = append(writes, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
		}
	}
	for _, n := range c.nodes[1:] {
		s := n.inst
		<-s.machine.Views().Wait(s.log.CommittedLSN())
		alters, err := testColumnarAlters(s.machine.Views(), ent.Mutations)
		if err != nil {
			tb.Fatalf("cow shard %s columnar alters for DDL %d: %v", s.id, metaLSN, err)
		}
		ans, err := s.adj.Commit(context.Background(), commitrequest.Request{
			Snapshot:       s.log.CommittedLSN(),
			Writes:         writes,
			Mutations:      slices.Concat(ent.Mutations, alters),
			Catalog:        s.machine.CatalogVersion(),
			ChangesCatalog: true,
			CatalogVersion: metaLSN,
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			tb.Fatalf("cow shard %s sync DDL %d = (%+v, %v)", s.id, metaLSN, ans, err)
		}
		<-s.machine.Views().Wait(ans.LSN)
		s.adj.Release(ans.LSN)
	}
	return nil
}

func (c *cowMultiFuzzCluster) execShared(tb testing.TB, steps ...Step) error {
	tb.Helper()
	mRes, mErr := c.router.global.proc.ExecuteTx(context.Background(), tenant.ID{}, steps, nil, nil)
	assertNoInternalError(tb, "multi shared ExecuteTx", steps[0].SQL, mErr)
	rRes, rErr := c.ref.inst.proc.ExecuteTx(context.Background(), tenant.ID{}, steps, nil, nil)
	assertNoInternalError(tb, "ref shared ExecuteTx", steps[0].SQL, rErr)
	if (mErr == nil) != (rErr == nil) || errorReason(mErr) != errorReason(rErr) {
		tb.Fatalf("shared ExecuteTx %q parity mismatch: multi=%v ref=%v", steps[0].SQL, mErr, rErr)
	}
	if mErr != nil {
		return mErr
	}
	c.mutated = true
	if len(mRes) != len(rRes) {
		tb.Fatalf("shared ExecuteTx %q step counts %d != %d", steps[0].SQL, len(mRes), len(rRes))
	}
	for i := range mRes {
		if mRes[i].Count != rRes[i].Count {
			tb.Fatalf("shared ExecuteTx %q step %d count %d != %d", steps[i].SQL, i, mRes[i].Count, rRes[i].Count)
		}
	}
	return nil
}

func (c *cowMultiFuzzCluster) execTenant(tb testing.TB, tnStr string, steps ...Step) error {
	tb.Helper()
	tn, err := tenant.Parse(tnStr, "fuzz tenant")
	if err != nil {
		tb.Fatal(err)
	}
	sh, err := c.router.ShardForTenant(tnStr)
	if err != nil {
		tb.Fatal(err)
	}
	inst := sh.(*instrumentedShard)
	mRes, mErr := inst.proc.ExecuteTx(context.Background(), tn, steps, nil, nil)
	assertNoInternalError(tb, "multi tenant ExecuteTx", steps[0].SQL, mErr)
	rRes, rErr := c.ref.inst.proc.ExecuteTx(context.Background(), tn, steps, nil, nil)
	assertNoInternalError(tb, "ref tenant ExecuteTx", steps[0].SQL, rErr)
	if (mErr == nil) != (rErr == nil) || errorReason(mErr) != errorReason(rErr) {
		tb.Fatalf("tenant(%s) ExecuteTx %q parity mismatch: multi=%v ref=%v", tnStr, steps[0].SQL, mErr, rErr)
	}
	if mErr != nil {
		return mErr
	}
	c.mutated = true
	if len(mRes) != len(rRes) {
		tb.Fatalf("tenant(%s) ExecuteTx %q step counts %d != %d", tnStr, steps[0].SQL, len(mRes), len(rRes))
	}
	for i := range mRes {
		if mRes[i].Count != rRes[i].Count {
			tb.Fatalf("tenant(%s) ExecuteTx %q step %d count %d != %d", tnStr, steps[i].SQL, i, mRes[i].Count, rRes[i].Count)
		}
	}
	return nil
}

func (c *cowMultiFuzzCluster) checkQuery(t *testing.T, tnStr, sql string, pageSize uint32) {
	t.Helper()
	var tn tenant.ID
	if tnStr != "" {
		var err error
		tn, err = tenant.Parse(tnStr, "fuzz query tenant")
		if err != nil {
			t.Fatal(err)
		}
	}
	if pageSize == 0 {
		var mSink, rSink fuzzRowsSink
		mErr := c.query.Query(t.Context(), tn, sql, nil, &mSink)
		assertNoInternalError(t, "multi Query", sql, mErr)
		rErr := c.ref.inst.proc.Query(t.Context(), tn, sql, nil, &rSink)
		assertNoInternalError(t, "ref Query", sql, rErr)
		if (mErr == nil) != (rErr == nil) || errorReason(mErr) != errorReason(rErr) {
			t.Fatalf("Query(%q, tn=%q) parity mismatch: multi=%v ref=%v", sql, tnStr, mErr, rErr)
		}
		if mErr != nil {
			return
		}
		if !columnsEqual(mSink.columns, rSink.columns) || !rowsEqual(mSink.rows, rSink.rows) {
			t.Fatalf("Query(%q, tn=%q) multi rows (%d) != ref rows (%d)", sql, tnStr, len(mSink.rows), len(rSink.rows))
		}
		return
	}

	walk := func(p *Processor, label string) ([][]types.Value, error) {
		var fwd, lastPage [][]types.Value
		var tok, lastPrev string
		for page := 0; page < 32; page++ {
			var sink fuzzRowsSink
			toks, err := p.QueryPage(t.Context(), tn, sql, nil, pageSize, tok, &sink)
			assertNoInternalError(t, label+" QueryPage(fwd)", sql, err)
			if err != nil {
				return nil, err
			}
			fwd = append(fwd, sink.rows...)
			lastPage = sink.rows
			lastPrev = toks.Prev
			if toks.Next == "" {
				break
			}
			tok = toks.Next
		}
		if lastPrev != "" {
			revPages := [][][]types.Value{lastPage}
			for prev, bPage := lastPrev, 0; prev != "" && bPage < 32; bPage++ {
				var sink fuzzRowsSink
				toks, err := p.QueryPage(t.Context(), tn, sql, nil, pageSize, prev, &sink)
				assertNoInternalError(t, label+" QueryPage(bwd)", sql, err)
				if err != nil {
					t.Fatalf("%s backward QueryPage(%q) failed after forward succeeded: %v", label, sql, err)
				}
				revPages = append(revPages, sink.rows)
				prev = toks.Prev
			}
			var bwd [][]types.Value
			for i := len(revPages) - 1; i >= 0; i-- {
				bwd = append(bwd, revPages[i]...)
			}
			if !rowsEqual(fwd, bwd) {
				t.Fatalf("%s QueryPage(%q, pageSize=%d) backward (%d) != forward (%d)", label, sql, pageSize, len(bwd), len(fwd))
			}
		}
		return fwd, nil
	}

	mRows, mErr := walk(c.query, "multi")
	rRows, rErr := walk(c.ref.inst.proc, "ref")
	if (mErr == nil) != (rErr == nil) || errorReason(mErr) != errorReason(rErr) {
		t.Fatalf("QueryPage(%q, tn=%q, size=%d) parity mismatch: multi=%v ref=%v", sql, tnStr, pageSize, mErr, rErr)
	}
	if mErr == nil && !rowsEqual(mRows, rRows) {
		t.Fatalf("QueryPage(%q, tn=%q, size=%d) multi (%d) != ref (%d)", sql, tnStr, pageSize, len(mRows), len(rRows))
	}
}

// FuzzMultiShardStatefulSQL decodes raw tape bytes into multi-step stateful
// programs (online ALTER TABLE DDL + 3-Store DML/Tx overlays + cross-tenant /
// paginated QueryPage) across a 10-node MultiCluster vs 1-shard Ref, resetting
// mutated state in microseconds via CoW (*vfs.Mem).Clone().
func FuzzMultiShardStatefulSQL(f *testing.F) {
	testport.SetSmallThresholds(true)
	f.Cleanup(func() { testport.SetSmallThresholds(false) })

	// Seed corpus exercising every opcode category (DDL, 3-store DML, overlays,
	// cross-store queries, and paginated forward/backward walks).
	seeds := [][]byte{
		{0, 1, 2, 3, 12, 13, 14, 15},
		{4, 1, 5, 2, 6, 3, 12, 14},
		{7, 0, 8, 1, 9, 2, 10, 3, 13, 15},
		{1, 1, 6, 0, 11, 2, 12, 13},
		{2, 0, 3, 1, 4, 2, 14, 15},
		{5, 0, 7, 1, 10, 0, 12, 13, 14},
	}
	for _, s := range seeds {
		f.Add(s)
	}

	base := newCowMultiFuzzBase(f)
	cluster := base.clone(f)
	f.Cleanup(func() {
		if cluster != nil {
			cluster.close(f)
			cluster = nil
		}
	})

	f.Fuzz(func(t *testing.T, tape []byte) {
		if len(tape) == 0 {
			return
		}
		var (
			addedSharedCols []string
			addedAOCols     []string
			stepCount       int
		)
		const maxSteps = 8
		for pos := 0; pos < len(tape) && stepCount < maxSteps; stepCount++ {
			op := tape[pos] % 16
			pos++
			arg := byte(0)
			if pos < len(tape) {
				arg = tape[pos]
				pos++
			}
			tnIdx := int(arg) % len(cluster.tenants)
			tn := cluster.tenants[tnIdx]
			idVal := 10 + int(arg%12)
			scoreVal := int(arg%7) - 1
			cities := []string{"'Tokyo'", "'Osaka'", "'Kyoto'", "NULL"}
			cityVal := cities[int(arg/4)%len(cities)]

			switch op {
			case 0: // Online DDL: ADD COLUMN ... DEFAULT on shared KV or AO.
				col := fmt.Sprintf("fc_%d", stepCount)
				if arg&1 == 0 {
					if err := cluster.ddl(t, step(fmt.Sprintf("ALTER TABLE f_items ADD COLUMN %s INT64 DEFAULT %d", col, int(arg%50)))); err == nil {
						addedSharedCols = append(addedSharedCols, col)
					}
				} else {
					if err := cluster.ddl(t, step(fmt.Sprintf("ALTER TABLE f_ao ADD COLUMN %s INT64 DEFAULT %d", col, int(arg%50)))); err == nil {
						addedAOCols = append(addedAOCols, col)
					}
				}
			case 1: // Online DDL: DROP previously added column or widen DECIMAL / DROP EXPRESSION.
				switch {
				case len(addedSharedCols) > 0 && arg&1 == 0:
					col := addedSharedCols[len(addedSharedCols)-1]
					addedSharedCols = addedSharedCols[:len(addedSharedCols)-1]
					_ = cluster.ddl(t, step("ALTER TABLE f_items DROP COLUMN "+col))
				case len(addedAOCols) > 0:
					col := addedAOCols[len(addedAOCols)-1]
					addedAOCols = addedAOCols[:len(addedAOCols)-1]
					_ = cluster.ddl(t, step("ALTER TABLE f_ao DROP COLUMN "+col))
				case arg&2 == 0:
					_ = cluster.ddl(t, step("ALTER TABLE f_items ALTER COLUMN amt SET DATA TYPE Nullable(DECIMAL(18, 2))"))
				default:
					_ = cluster.ddl(t, step("ALTER TABLE f_items ALTER COLUMN g DROP EXPRESSION"))
				}
			case 2: // Shared KV upsert ON CONFLICT (id) or (code).
				if arg&1 == 0 {
					_ = cluster.execShared(t, step(fmt.Sprintf(
						"INSERT INTO f_items (id, code, score, amt, city, tags, org_id) VALUES (%d, 'fc_%d', %d, 2.25, %s, ARRAY['x'], 1) ON CONFLICT (id) DO UPDATE SET score = excluded.score, city = excluded.city",
						idVal, idVal, scoreVal, cityVal,
					)))
				} else {
					_ = cluster.execShared(t, step(fmt.Sprintf(
						"INSERT INTO f_items (id, code, score, amt, city, tags, org_id) VALUES (%d, 'c1', %d, 1.00, %s, ARRAY['z'], 2) ON CONFLICT (code) DO UPDATE SET score = excluded.score",
						idVal+100, scoreVal, cityVal,
					)))
				}
			case 3: // Shared KV PK-moving UPDATE chain inside one Tx.
				_ = cluster.execShared(t,
					step(fmt.Sprintf("INSERT INTO f_items (id, code, score, amt, city, tags, org_id) VALUES (%d, 'mv_%d', %d, 0.00, %s, ARRAY['m'], 1) ON CONFLICT (id) DO NOTHING", idVal+200, idVal, scoreVal, cityVal)),
					step(fmt.Sprintf("UPDATE f_items SET id = %d, score = %d WHERE id = %d", idVal+300, scoreVal+5, idVal+200)),
				)
			case 4: // Tenant KV INSERT / UPDATE / DELETE (including LINK delete attempt).
				if arg&1 == 0 {
					_ = cluster.execTenant(t, tn,
						step(fmt.Sprintf("INSERT INTO f_t_orgs (tn, id, name) VALUES ('%s', 1, 'org_1') ON CONFLICT (id) DO NOTHING", tn)),
						step(fmt.Sprintf("INSERT INTO f_t_items (tn, id, code, score, city, org_id) VALUES ('%s', %d, 'tc_%d', %d, %s, 1) ON CONFLICT (id) DO UPDATE SET score = excluded.score", tn, idVal, idVal, scoreVal, cityVal)),
					)
				} else {
					_ = cluster.execTenant(t, tn, step("DELETE FROM f_t_orgs WHERE id = 1"))
				}
			case 5: // Shared Append-Only INSERT (same-timestamp cluster + ZoneMap 64B boundary).
				sLit := fmt.Sprintf("'%s%c'", strings.Repeat("p", 64), 'a'+byte(arg%4))
				_ = cluster.execShared(t, step(fmt.Sprintf(
					"INSERT INTO f_ao (at, k, s) VALUES (TIMESTAMP '2026-03-01T00:00:00Z', %d, %s), (TIMESTAMP '2026-03-01T00:00:00Z', %d, 'short')",
					scoreVal, sLit, scoreVal+1,
				)))
			case 6: // Tenant Append-Only INSERT.
				_ = cluster.execTenant(t, tn, step(fmt.Sprintf(
					"INSERT INTO f_t_ao (tn, at, k, s) VALUES ('%s', TIMESTAMP '2026-03-01T06:00:00Z', %d, %s)",
					tn, scoreVal, cityVal,
				)))
			case 7: // Stream EMIT + NAMED + ON CONFLICT IGNORE + CANCEL overlay.
				nm := fmt.Sprintf("fn_%d", arg%4)
				if arg&1 == 0 {
					_ = cluster.execShared(t,
						step(fmt.Sprintf("EMIT INTO f_stream TYPE 'e_%d' PAYLOAD X'aa' VISIBLE AFTER INTERVAL '1 hour' NAMED '%s' ON CONFLICT IGNORE", arg, nm)),
						step(fmt.Sprintf("CANCEL FROM f_stream NAMED '%s'", nm)),
					)
				} else {
					_ = cluster.execTenant(t, tn,
						step(fmt.Sprintf("EMIT INTO f_stream TYPE 'te_%d' PAYLOAD X'bb' VISIBLE AFTER INTERVAL '1 hour' NAMED '%s' ON CONFLICT IGNORE", arg, nm)),
					)
				}
			case 8: // TRUNCATE + re-insert on shared AO or KV.
				if arg&1 == 0 {
					_ = cluster.execShared(t,
						step("TRUNCATE TABLE f_ao"),
						step("INSERT INTO f_ao (at, k, s) VALUES (TIMESTAMP '2026-03-03T00:00:00Z', 9, 'post_tr')"),
					)
				} else {
					_ = cluster.execTenant(t, tn, step(fmt.Sprintf("PURGE TENANT '%s'", tn)))
				}
			case 9: // Cross-tenant KV + REF path differential query.
				cluster.checkQuery(t, "", "SELECT tn, id, score, city, org.name FROM f_t_items WHERE score IS NOT NULL OR city = 'Tokyo' ORDER BY tn, id", 0)
			case 10: // Cross-store WITH + UNION ALL + GROUP BY differential query.
				cluster.checkQuery(t, "", "WITH u AS (SELECT 'kv' AS s, count(*) AS c FROM f_t_items UNION ALL SELECT 'ao' AS s, count(*) AS c FROM f_t_ao UNION ALL SELECT 'st' AS s, count(*) AS c FROM f_stream) SELECT s, sum(c) FROM u GROUP BY s ORDER BY s", 0)
			case 11: // Shared Append-Only vectorized GROUP BY + TLP check.
				cluster.checkQuery(t, "", "SELECT k, count(*), min(s) FROM f_ao WHERE k >= -1 GROUP BY k ORDER BY k", 0)
			case 12: // Paginated single-tenant KV forward & backward walk.
				cluster.checkQuery(t, tn, "SELECT id, score, city FROM f_t_items ORDER BY score DESC NULLS LAST, id ASC", uint32(1+(arg%3)))
			case 13: // Paginated shared KV with path forward & backward walk.
				cluster.checkQuery(t, "", "SELECT id, city, org.name FROM f_items ORDER BY city NULLS FIRST, id ASC", uint32(1+(arg%3)))
			case 14: // Paginated single-tenant Append-Only DESC forward & backward walk.
				cluster.checkQuery(t, tn, "SELECT at, k, s FROM f_t_ao ORDER BY at DESC", uint32(1+(arg%2)))
			case 15: // Paginated scheduled_events NoTenant DESC forward & backward walk.
				cluster.checkQuery(t, "", "SELECT type, visible_at FROM scheduled_events(f_stream) WHERE tenant IS NULL ORDER BY visible_at DESC", 1)
			}
		}

		// Always run a final cross-store parity check across MultiCluster vs Ref.
		cluster.checkQuery(t, "", "SELECT id, score, city FROM f_items ORDER BY id", 0)
		cluster.checkQuery(t, "", "SELECT tn, id, score FROM f_t_items ORDER BY tn, id", 0)

		// Reset mutated state in microseconds via CoW (*vfs.Mem).Clone().
		if cluster.mutated {
			cluster.close(t)
			cluster = base.clone(t)
		}
	})
}
