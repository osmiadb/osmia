package conformance

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file are scale checks of the log. They change the number
// of requests or the length of time, and count the log lines at the level
// info or higher.

// scaleRequests is the number of rounds of requests of the smaller run of a
// scale check. The larger run sends scaleFactor times as many.
const scaleRequests = 20

// scaleFactor is how many times more requests the larger run sends.
const scaleFactor = 10

// logLineMargin is the margin of error of the count of the log lines at info
// or higher. The server writes these lines when its state changes, not when
// time passes, so the count does not depend on timing, and the margin is 0.
const logLineMargin = 0

// infoLevels are the levels of the log lines that the scale checks count.
var infoLevels = map[any]bool{"info": true, "warn": true, "error": true}

func TestScaleLogLinesDoNotGrowWithRequests(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo and AdvanceClock only"),
		run: func(t *testing.T, c combination) {
			small := eventCounts(t, logLinesAfterRequests(t, c, scaleRequests))
			large := eventCounts(t, logLinesAfterRequests(t, c, scaleRequests*scaleFactor))
			if total(large) > total(small)+logLineMargin {
				t.Errorf("%d rounds of requests gave %d log lines at info or higher, and %d rounds gave %d, want at most %d more: %v and %v",
					scaleRequests, total(small), scaleRequests*scaleFactor, total(large), logLineMargin, small, large)
			}
			for event, n := range large {
				if n > small[event]+logLineMargin {
					t.Errorf("event %s: %d rounds of requests gave %d lines, and %d rounds gave %d, want at most %d more",
						event, scaleRequests, small[event], scaleRequests*scaleFactor, n, logLineMargin)
				}
			}
			// The server stays in memory for the whole run, so the line of
			// that state comes once, and does not repeat under load.
			if c.configuration == configInMemory && large["in_memory_mode"] != 1 {
				t.Errorf("%d rounds of requests gave %d lines of in_memory_mode, want 1", scaleRequests*scaleFactor, large["in_memory_mode"])
			}
		},
	})
}

// logLinesAfterRequests starts a server, sends it n rounds of requests
// through the entry point of c, stops it, and returns all its log lines. Each
// round has a request that the server can answer and a request that it must
// reject, so that the check covers both paths.
func logLinesAfterRequests(t *testing.T, c combination, n int) []outputLine {
	t.Helper()
	s := startIn(t, c.configuration)
	cl := newClient(t, s, c.entryPoint)
	for range n {
		if got := cl.getServerInfo(t); got.code != 0 && got.code != connect.CodeUnimplemented {
			t.Fatalf("GetServerInfo = %+v, want a response or UNIMPLEMENTED", got)
		}
		res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(-time.Second)})
		if got := record(t, "AdvanceClock", res, err); got.code == 0 {
			t.Fatalf("AdvanceClock with a negative delta = %+v, want an error", got)
		}
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	return s.p.logLines()
}

// eventCounts returns the number of the log lines at info or higher for each
// event. It fails the test when such a line has no event.
func eventCounts(t *testing.T, lines []outputLine) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for _, l := range lines {
		if !infoLevels[l.fields["level"]] {
			continue
		}
		event, ok := l.fields["event"].(string)
		if !ok {
			t.Fatalf("a log line at %v has no event: %s", l.fields["level"], l.text)
		}
		counts[event]++
	}
	return counts
}

// total returns the sum of the counts.
func total(counts map[string]int) int {
	n := 0
	for v := range maps.Values(counts) {
		n += v
	}
	return n
}

// idleHours is how long, in hours of the virtual clock, the idle check lets
// the server stay idle.
const idleHours = 72

func TestScaleIdleServerDoesNotRepeatLogLines(t *testing.T) {
	parallel(t)
	s := startServer(t)
	cl := newClient(t, s, entryGRPC)
	for range idleHours {
		res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)})
		got := record(t, "AdvanceClock", res, err)
		if got.code != 0 {
			t.Fatalf("AdvanceClock by 1h = %+v, want a response", got)
		}
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	for event, n := range eventCounts(t, s.p.logLines()) {
		if n != 1 {
			t.Errorf("event %s: %d lines over %d idle hours of the virtual clock, want 1", event, n, idleHours)
		}
	}
}

// Key-ordered pagination seeks directly to the page_token boundary instead of
// scanning preceding rows: scaling table size and page position by 10x (so
// that the preceding prefix exceeds the 64 MiB scan cutoff and statement
// working-memory limit) returns full forward and backward pages at the deep
// boundary without cutting off or overflowing statement_memory.
func TestScaleKeyOrderPaginationDoesNotScanPrefix(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("loading 80-100 MiB scaling tables does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("it loads rows in batches and measures Query pagination scaling, which does not depend on send mode"),
		large:  true,
		run: func(t *testing.T, c combination) {
			run := func(t *testing.T, totalRows, targetPos int, startProbeSize uint32, expectStartCutoff bool, wantForward, wantBackward []int64) {
				t.Helper()
				s := startIn(t, c.configuration)
				cl := newClient(t, s, c.entryPoint)
				cl.execDDL(t, sqlStep("CREATE TABLE pscale (id INT64, pad STRING, PRIMARY KEY (id))"))
				// 512 KiB per row: 20 rows = 10 MiB (1x), 200 rows = 100 MiB (10x).
				const padBytes = 512 << 10
				pad := strings.Repeat("k", padBytes)
				for i := 1; i <= totalRows; i += 20 {
					var steps []*osmiav1.SqlStep
					for j := i; j < i+20 && j <= totalRows; j++ {
						steps = append(steps, sqlStep("INSERT INTO pscale (id, pad) VALUES ($p1, $p2)", int64Value(int64(j)), stringValue(pad)))
					}
					cl.batch(t, steps...)
				}

				sql := "SELECT id, pad FROM pscale ORDER BY id"

				// Confirm the 64 MiB scan cutoff is active from the start on the 10x
				// dataset while the 1x dataset fits in one page.
				outStart, resStart := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: startProbeSize})
				if outStart.code != 0 {
					t.Fatalf("start probe (totalRows=%d, pageSize=%d) failed: %+v", totalRows, startProbeSize, outStart)
				}
				var tok string
				seen := 0
				if expectStartCutoff {
					if len(resStart.GetRows()) == 0 || len(resStart.GetRows()) >= targetPos || resStart.GetNextPageToken() == "" {
						t.Fatalf("start probe (totalRows=%d, pageSize=%d) returned %d rows (next=%q), want 1..%d rows with non-empty next_page_token",
							totalRows, startProbeSize, len(resStart.GetRows()), resStart.GetNextPageToken(), targetPos-1)
					}
					seen = len(resStart.GetRows())
					tok = resStart.GetNextPageToken()
				} else if len(resStart.GetRows()) != totalRows || resStart.GetNextPageToken() != "" {
					t.Fatalf("start probe (totalRows=%d, pageSize=%d) returned %d rows (next=%q), want %d rows with empty next_page_token",
						totalRows, startProbeSize, len(resStart.GetRows()), resStart.GetNextPageToken(), totalRows)
				}

				for seen < targetPos {
					step := uint32(targetPos - seen)
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: step, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("advance to %d failed at %d: %+v", targetPos, seen, out)
					}
					if res.GetNextPageToken() == "" {
						t.Fatalf("exhausted rows at %d before reaching %d", seen, targetPos)
					}
					if len(res.GetRows()) == 0 {
						t.Fatalf("advance to %d made no progress at %d (hit scan cutoff before boundary)", targetPos, seen)
					}
					seen += len(res.GetRows())
					tok = res.GetNextPageToken()
				}

				outFwd, resFwd := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 5, PageToken: tok})
				if outFwd.code != 0 {
					t.Fatalf("deep forward page at %d failed: %+v", targetPos, outFwd)
				}
				if got := rowInt64s(resFwd.GetRows(), 0); !slices.Equal(got, wantForward) {
					t.Fatalf("deep forward page at %d = %v, want %v", targetPos, got, wantForward)
				}
				for i, p := range rowStrings(resFwd.GetRows(), 1) {
					if len(p) != padBytes {
						t.Fatalf("deep forward page row %d pad len = %d, want %d", i, len(p), padBytes)
					}
				}
				if resFwd.GetPrevPageToken() == "" {
					t.Fatalf("deep forward page at %d returned empty prev_page_token", targetPos)
				}

				outBwd, resBwd := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 5, PageToken: resFwd.GetPrevPageToken()})
				if outBwd.code != 0 {
					t.Fatalf("deep backward page at %d failed: %+v", targetPos, outBwd)
				}
				if got := rowInt64s(resBwd.GetRows(), 0); !slices.Equal(got, wantBackward) {
					t.Fatalf("deep backward page at %d = %v, want %v", targetPos, got, wantBackward)
				}
				for i, p := range rowStrings(resBwd.GetRows(), 1) {
					if len(p) != padBytes {
						t.Fatalf("deep backward page row %d pad len = %d, want %d", i, len(p), padBytes)
					}
				}
				if resBwd.GetPrevPageToken() == "" || resBwd.GetNextPageToken() == "" {
					t.Fatalf("deep backward page at %d tokens = (prev=%q, next=%q), want both non-empty",
						targetPos, resBwd.GetPrevPageToken(), resBwd.GetNextPageToken())
				}

				if code := s.stop(t); code != 0 {
					t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
				}
			}

			// 1x: 20 rows x 512 KiB = 10 MiB, deep pos 15 (7.5 MiB prefix).
			run(t, 20, 15, 20, false, []int64{16, 17, 18, 19, 20}, []int64{11, 12, 13, 14, 15})
			// 10x: 200 rows x 512 KiB = 100 MiB, deep pos 150 (75 MiB prefix > 64 MiB).
			run(t, 200, 150, 155, true, []int64{151, 152, 153, 154, 155}, []int64{146, 147, 148, 149, 150})
		},
	})
}

// Non-key-ordered pagination uses a bounded heap of page_size + 1 rows and
// releases evicted rows from statement_memory: scaling the dataset 10x from
// 8 MiB to 80 MiB (above the 64 MiB statement_memory limit) overflows an
// unpaginated sort while paginated forward and backward queries succeed.
func TestScaleNonKeyOrderPaginationWorkingMemoryStaysBounded(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("loading 80-100 MiB scaling tables does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("it loads rows in batches and measures Query pagination scaling, which does not depend on send mode"),
		large:  true,
		run: func(t *testing.T, c combination) {
			run := func(t *testing.T, totalRows int, expectUnpaginatedOverflow bool) {
				t.Helper()
				s := startIn(t, c.configuration)
				cl := newClient(t, s, c.entryPoint)
				cl.execDDL(t, sqlStep("CREATE TABLE hscale (id INT64, rank INT64, pad STRING, PRIMARY KEY (id))"))
				pad := strings.Repeat("h", 512<<10)
				for i := 1; i <= totalRows; i += 20 {
					var steps []*osmiav1.SqlStep
					for j := i; j < i+20 && j <= totalRows; j++ {
						steps = append(steps, sqlStep("INSERT INTO hscale (id, rank, pad) VALUES ($p1, $p2, $p3)",
							int64Value(int64(j)), int64Value(int64(j*10)), stringValue(pad)))
					}
					cl.batch(t, steps...)
				}

				sql := "SELECT id, rank, pad FROM hscale ORDER BY rank DESC"
				outFull, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql})
				if expectUnpaginatedOverflow {
					if outFull.reason != "SIZE_LIMIT_EXCEEDED" || outFull.metadata["limit"] != "statement_memory" {
						t.Fatalf("unpaginated %d rows = %+v, want SIZE_LIMIT_EXCEEDED(limit=statement_memory)", totalRows, outFull)
					}
				} else if outFull.code != 0 {
					t.Fatalf("unpaginated %d rows failed: %+v", totalRows, outFull)
				}

				// Paginated forward page 1, forward page 2, and backward back to page 1 must all succeed.
				out1, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 3})
				if out1.code != 0 || p1.GetNextPageToken() == "" {
					t.Fatalf("paginated %d rows page 1 failed: %+v", totalRows, out1)
				}
				want1 := []int64{int64(totalRows), int64(totalRows - 1), int64(totalRows - 2)}
				if got := rowInt64s(p1.GetRows(), 0); !slices.Equal(got, want1) {
					t.Fatalf("paginated %d rows page 1 = %v, want %v", totalRows, got, want1)
				}
				out2, p2 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 3, PageToken: p1.GetNextPageToken()})
				if out2.code != 0 || p2.GetPrevPageToken() == "" {
					t.Fatalf("paginated %d rows page 2 failed: %+v", totalRows, out2)
				}
				want2 := []int64{int64(totalRows - 3), int64(totalRows - 4), int64(totalRows - 5)}
				if got := rowInt64s(p2.GetRows(), 0); !slices.Equal(got, want2) {
					t.Fatalf("paginated %d rows page 2 = %v, want %v", totalRows, got, want2)
				}
				outPrev, pPrev := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 3, PageToken: p2.GetPrevPageToken()})
				if outPrev.code != 0 {
					t.Fatalf("paginated %d rows prev page failed: %+v", totalRows, outPrev)
				}
				if got := rowInt64s(pPrev.GetRows(), 0); !slices.Equal(got, want1) {
					t.Fatalf("paginated %d rows prev page = %v, want %v", totalRows, got, want1)
				}
				if code := s.stop(t); code != 0 {
					t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
				}
			}

			// 1x: 16 rows x 512 KiB = 8 MiB (fits in 64 MiB).
			run(t, 16, false)
			// 10x: 160 rows x 512 KiB = 80 MiB (exceeds 64 MiB unpaginated, succeeds paginated).
			run(t, 160, true)
		},
	})
}

// Key-ordered bitmap pagination over a multi-index WHERE plus ORDER BY on a
// separate indexed column seeks directly to the page_token boundary in the
// ORDER BY index's 0x00 forward entries instead of scanning preceding rows:
// scaling dataset size and page position by 10x (so that the preceding prefix
// exceeds the 64 MiB scan cutoff) returns full forward and backward pages at
// the deep boundary with zero errors.
func TestScaleBitmapKeyOrderPaginationDoesNotScanPrefix(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("loading 80-100 MiB scaling tables does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("it loads rows in batches and measures Query pagination scaling, which does not depend on send mode"),
		large:  true,
		run: func(t *testing.T, c combination) {
			run := func(t *testing.T, totalRows, targetPos int, startProbeSize uint32, expectStartCutoff bool, wantForward, wantBackward []int64) {
				t.Helper()
				s := startIn(t, c.configuration)
				cl := newClient(t, s, c.entryPoint)
				cl.execDDL(t, sqlStep(
					"CREATE TABLE bmscale (id INT64, grp INT64, tag STRING, ord INT64, pad STRING, PRIMARY KEY (id), INDEX (grp), INDEX (tag), INDEX (ord))",
				))
				const padBytes = 512 << 10
				pad := strings.Repeat("b", padBytes)
				for i := 1; i <= totalRows; i += 20 {
					var steps []*osmiav1.SqlStep
					for j := i; j < i+20 && j <= totalRows; j++ {
						steps = append(steps, sqlStep(
							"INSERT INTO bmscale (id, grp, tag, ord, pad) VALUES ($p1, 1, 'hot', $p2, $p3)",
							int64Value(int64(j)), int64Value(int64(j*10)), stringValue(pad),
						))
					}
					cl.batch(t, steps...)
				}

				const sql = "SELECT id, pad FROM bmscale WHERE grp = 1 AND tag = 'hot' ORDER BY ord ASC"
				cl.checkBoth(t, "EXPLAIN "+sql, nil, explainColumns, []*osmiav1.Row{
					keyRead("bmscale", "INDEX", "grp", "grp"),
					withScope(keyRead("bmscale", "INDEX", "ord"), "ADAPTIVE"),
					keyRead("bmscale", "INDEX", "tag", "tag"),
				}, true)

				outStart, resStart := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: startProbeSize})
				if outStart.code != 0 {
					t.Fatalf("bitmap start probe (totalRows=%d, pageSize=%d) failed: %+v", totalRows, startProbeSize, outStart)
				}
				var tok string
				seen := 0
				if expectStartCutoff {
					if len(resStart.GetRows()) == 0 || len(resStart.GetRows()) >= targetPos || resStart.GetNextPageToken() == "" {
						t.Fatalf("bitmap start probe (totalRows=%d, pageSize=%d) returned %d rows (next=%q), want 1..%d rows with non-empty next_page_token",
							totalRows, startProbeSize, len(resStart.GetRows()), resStart.GetNextPageToken(), targetPos-1)
					}
					seen = len(resStart.GetRows())
					tok = resStart.GetNextPageToken()
				} else if len(resStart.GetRows()) != totalRows || resStart.GetNextPageToken() != "" {
					t.Fatalf("bitmap start probe (totalRows=%d, pageSize=%d) returned %d rows (next=%q), want %d rows with empty next_page_token",
						totalRows, startProbeSize, len(resStart.GetRows()), resStart.GetNextPageToken(), totalRows)
				}

				advancePages := 0
				for seen < targetPos {
					step := uint32(targetPos - seen)
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: step, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("bitmap advance to %d failed at %d: %+v", targetPos, seen, out)
					}
					if res.GetNextPageToken() == "" {
						t.Fatalf("bitmap exhausted rows at %d before reaching %d", seen, targetPos)
					}
					if len(res.GetRows()) == 0 {
						t.Fatalf("bitmap advance to %d made no progress at %d (hit scan cutoff before boundary)", targetPos, seen)
					}
					seen += len(res.GetRows())
					tok = res.GetNextPageToken()
					advancePages++
				}

				outFwd, resFwd := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 5, PageToken: tok})
				if outFwd.code != 0 {
					t.Fatalf("bitmap deep forward page at %d failed: %+v", targetPos, outFwd)
				}
				if got := rowInt64s(resFwd.GetRows(), 0); !slices.Equal(got, wantForward) {
					t.Fatalf("bitmap deep forward page at %d = %v, want %v", targetPos, got, wantForward)
				}
				for i, p := range rowStrings(resFwd.GetRows(), 1) {
					if len(p) != padBytes {
						t.Fatalf("bitmap deep forward page row %d pad len = %d, want %d", i, len(p), padBytes)
					}
				}
				if resFwd.GetPrevPageToken() == "" {
					t.Fatalf("bitmap deep forward page at %d returned empty prev_page_token", targetPos)
				}

				outBwd, resBwd := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 5, PageToken: resFwd.GetPrevPageToken()})
				if outBwd.code != 0 {
					t.Fatalf("bitmap deep backward page at %d failed: %+v", targetPos, outBwd)
				}
				if got := rowInt64s(resBwd.GetRows(), 0); !slices.Equal(got, wantBackward) {
					t.Fatalf("bitmap deep backward page at %d = %v, want %v", targetPos, got, wantBackward)
				}
				for i, p := range rowStrings(resBwd.GetRows(), 1) {
					if len(p) != padBytes {
						t.Fatalf("bitmap deep backward page row %d pad len = %d, want %d", i, len(p), padBytes)
					}
				}
				if resBwd.GetPrevPageToken() == "" || resBwd.GetNextPageToken() == "" {
					t.Fatalf("bitmap deep backward page at %d tokens = (prev=%q, next=%q), want both non-empty",
						targetPos, resBwd.GetPrevPageToken(), resBwd.GetNextPageToken())
				}
				t.Logf("bitmap key-order scale (%s) totalRows=%d targetPos=%d startProbeRows=%d advancePages=%d fwdRows=%d bwdRows=%d",
					c.configuration, totalRows, targetPos, len(resStart.GetRows()), advancePages, len(resFwd.GetRows()), len(resBwd.GetRows()))

				if code := s.stop(t); code != 0 {
					t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
				}
			}

			// 1x: 20 rows x 512 KiB = 10 MiB, deep pos 15 (7.5 MiB prefix).
			run(t, 20, 15, 20, false, []int64{16, 17, 18, 19, 20}, []int64{11, 12, 13, 14, 15})
			// 10x: 200 rows x 512 KiB = 100 MiB, deep pos 150 (75 MiB prefix > 64 MiB).
			run(t, 200, 150, 155, true, []int64{151, 152, 153, 154, 155}, []int64{146, 147, 148, 149, 150})
		},
	})
}
