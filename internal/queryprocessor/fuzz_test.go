package queryprocessor

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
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
		step("CREATE TABLE ledger (" +
			"tn STRING, " +
			"id INT64, " +
			"amt DECIMAL(12, 2), " +
			"ratio FLOAT64, " +
			"span INTERVAL, " +
			"org Nullable(REF(orgs)), " +
			"TENANT KEY (tn), " +
			"PRIMARY KEY (id), " +
			"INDEX (amt), " +
			"INDEX (ratio))"),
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
		step("INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES " +
			"('t1', 1, 'c1', 10, '{\"a\":1,\"b\":\"hi\",\"arr\":[10,20]}', ARRAY['x','y'], STRUCT('Tokyo', 1), MAP['k' => 'v'], 1), " +
			"('t1', 2, 'c2', 20, '{\"a\":2,\"nested\":{\"flag\":true}}', ARRAY['y','z'], STRUCT('Osaka', NULL), MAP[], NULL), " +
			"('t1', 5, 'c5', 10, '{\"a\":5,\"b\":\"bye\"}', ARRAY['x'], STRUCT('Tokyo', 2), MAP['k' => 'w'], 1)"),
		step("INSERT INTO ledger (tn, id, amt, ratio, span, org) VALUES " +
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
		step("INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES " +
			"('t2', 10, 'c10', 30, '{\"a\":3}', ARRAY['z'], STRUCT('Kyoto', 3), MAP['role' => 'admin'], 2)"),
		step("INSERT INTO ledger (tn, id, amt, ratio, span, org) VALUES " +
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
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES ('t1', 3, 'c3', 50, '{}', ARRAY['a'], STRUCT('Nagoya', 2), MAP['m' => 'n'], 1) RETURNING id, city", "t1", nil, 0, ""},
		{"INSERT INTO items (tn, id, code, score, doc, tags, meta, attrs, org) VALUES ('t1', 1, 'c1', 99, '{}', ARRAY[], STRUCT('Sapporo', NULL), MAP[], NULL) ON CONFLICT (id) DO UPDATE SET score = excluded.score", "t1", nil, 0, ""},
		{"INSERT INTO ledger (tn, id, amt, ratio, span, org) VALUES ('t1', 1, 99.95, -0.0e0, INTERVAL '5 minutes', 1) ON CONFLICT (id) DO UPDATE SET amt = excluded.amt, ratio = excluded.ratio RETURNING id, amt, org.name", "t1", nil, 0, ""},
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
			if q, ok := parsed.Statement.(*syntax.Query); ok && len(q.OrderBy) > 0 {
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
			h = newFuzzHarness(t)
		}
	})
}
