package queryprocessor

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type dmlWorkReads struct {
	cursorKeys    uint64
	rangeStarts   uint64
	emptySeeks    uint64
	pointGets     uint64
	subqueryReads uint64
}

type dmlWorkStorage struct {
	Storage
	subTableID    ids.ObjectID
	cursorKeys    atomic.Uint64
	rangeStarts   atomic.Uint64
	emptySeeks    atomic.Uint64
	pointGets     atomic.Uint64
	subqueryReads atomic.Uint64
}

func (s *dmlWorkStorage) reset() {
	s.cursorKeys.Store(0)
	s.rangeStarts.Store(0)
	s.emptySeeks.Store(0)
	s.pointGets.Store(0)
	s.subqueryReads.Store(0)
}

func (s *dmlWorkStorage) counts() dmlWorkReads {
	return dmlWorkReads{
		cursorKeys:    s.cursorKeys.Load(),
		rangeStarts:   s.rangeStarts.Load(),
		emptySeeks:    s.emptySeeks.Load(),
		pointGets:     s.pointGets.Load(),
		subqueryReads: s.subqueryReads.Load(),
	}
}

func (s *dmlWorkStorage) isSubKey(key []byte) bool {
	if s.subTableID == 0 || len(key) == 0 {
		return false
	}
	rowGrp := tablekey.TableRowGroupSpan(s.subTableID)
	if bytes.Compare(key, rowGrp.Start) >= 0 && bytes.Compare(key, rowGrp.End) < 0 {
		return true
	}
	return false
}

func (s *dmlWorkStorage) overlapsSub(lower, upper []byte) bool {
	if s.subTableID == 0 {
		return false
	}
	rowGrp := tablekey.TableRowGroupSpan(s.subTableID)
	if len(upper) == 0 {
		return bytes.Compare(lower, rowGrp.Start) >= 0 && bytes.Compare(lower, rowGrp.End) < 0
	}
	return bytes.Compare(lower, rowGrp.End) < 0 && bytes.Compare(rowGrp.Start, upper) < 0
}

func (s *dmlWorkStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return dmlWorkView{View: v, s: s}, nil
}

type dmlWorkView struct {
	View
	s *dmlWorkStorage
}

// Columnar disables columnar projections so reads stay visible on KV cursors.
func (v dmlWorkView) Columnar() (colpart.State, bool) {
	return nil, false
}

func (v dmlWorkView) countScan(
	scan func(lower, upper []byte, fn func(key, value []byte) error) error,
	lower, upper []byte,
	fn func(key, value []byte) error,
) error {
	v.s.rangeStarts.Add(1)
	isSub := v.s.overlapsSub(lower, upper)
	var seen uint64
	err := scan(lower, upper, func(key, value []byte) error {
		seen++
		if isSub || v.s.isSubKey(key) {
			v.s.subqueryReads.Add(1)
		} else if k, ok := keys.KindOf(key); ok && k == keys.TableRow {
			v.s.cursorKeys.Add(1)
		}
		return fn(key, value)
	})
	if err == nil && seen == 0 {
		v.s.emptySeeks.Add(1)
	}
	return err
}

func (v dmlWorkView) Get(key []byte) ([]byte, bool, error) {
	if v.s.isSubKey(key) {
		v.s.subqueryReads.Add(1)
	} else if k, ok := keys.KindOf(key); ok && k == keys.TableRow {
		v.s.pointGets.Add(1)
	}
	return v.View.Get(key)
}

func (v dmlWorkView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.countScan(v.View.Scan, lower, upper, fn)
}

func (v dmlWorkView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.countScan(v.View.ScanReverse, lower, upper, fn)
}

func (v dmlWorkView) Cursor() (cursor.RangeCursor, error) {
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	return dmlWorkCursor{RangeCursor: c, v: v}, nil
}

type dmlWorkCursor struct {
	cursor.RangeCursor
	v dmlWorkView
}

func (c dmlWorkCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.v.countScan(c.RangeCursor.Scan, lower, upper, fn)
}

func (c dmlWorkCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.v.countScan(c.RangeCursor.ScanReverse, lower, upper, fn)
}

type dmlWorkCommitCounts struct {
	totalCommits          uint64
	singleCommits         uint64
	bucketProgressCommits uint64
	metaFinalCommits      uint64
}

type dmlWorkAdj struct {
	Adjudicator
	totalCommits          atomic.Uint64
	singleCommits         atomic.Uint64
	bucketProgressCommits atomic.Uint64
	metaFinalCommits      atomic.Uint64
}

func (a *dmlWorkAdj) reset() {
	a.totalCommits.Store(0)
	a.singleCommits.Store(0)
	a.bucketProgressCommits.Store(0)
	a.metaFinalCommits.Store(0)
}

func (a *dmlWorkAdj) counts() dmlWorkCommitCounts {
	return dmlWorkCommitCounts{
		totalCommits:          a.totalCommits.Load(),
		singleCommits:         a.singleCommits.Load(),
		bucketProgressCommits: a.bucketProgressCommits.Load(),
		metaFinalCommits:      a.metaFinalCommits.Load(),
	}
}

func (a *dmlWorkAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := a.Adjudicator.Commit(ctx, req)
	if err == nil && ans.Kind == commitrequest.Committed {
		a.totalCommits.Add(1)
		hasProg := false
		hasMetaJob := false
		hasActiveJob := false
		classify := func(key []byte) {
			k, ok := keys.KindOf(key)
			if !ok {
				return
			}
			hasProg = hasProg || k == keys.JobProgress
			hasMetaJob = hasMetaJob || k == keys.Job
			hasActiveJob = hasActiveJob || k == keys.ActiveDmlJob
		}
		for _, w := range req.Writes {
			classify(w.Lower)
		}
		if hasProg {
			a.bucketProgressCommits.Add(1)
		} else if hasMetaJob && !hasActiveJob {
			a.metaFinalCommits.Add(1)
		} else {
			a.singleCommits.Add(1)
		}
	}
	return ans, err
}

type dmlWorkFixture struct {
	env     *env
	proc    *Processor
	storage *dmlWorkStorage
	adj     *dmlWorkAdj
}

func (f *dmlWorkFixture) attach(p *Processor, subID ids.ObjectID) {
	f.proc = p
	f.storage = &dmlWorkStorage{Storage: p.storage, subTableID: subID}
	f.adj = &dmlWorkAdj{Adjudicator: p.adj}
	p.storage = f.storage
	p.adj = f.adj
}

func seedDMLWorkFixture(t *testing.T, rowCount int) *dmlWorkFixture {
	t.Helper()
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TABLE items (id INT64, v INT64, note STRING, PRIMARY KEY (id), INDEX (v))"),
		step("CREATE TABLE dst (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE ref (id INT64, PRIMARY KEY (id))"),
	)
	const chunkSize = 50
	for start := 1; start <= rowCount; start += chunkSize {
		end := min(start+chunkSize-1, rowCount)
		var b strings.Builder
		b.WriteString("INSERT INTO items (id, v, note) VALUES ")
		for i := start; i <= end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			v := i
			if i == 7 || i == 15 {
				v = 3
			}
			fmt.Fprintf(&b, "(%d, %d, 'n')", i, v)
		}
		batch(t, p, step(b.String()))
	}
	batch(t, p, step("INSERT INTO ref (id) VALUES (7), (8)"))
	subID := tableIDOf(t, p, "ref")
	f := &dmlWorkFixture{env: e}
	f.attach(p, subID)
	return f
}

func seedCrossTenantDMLWorkFixture(t *testing.T, rowCount int) (*dmlWorkFixture, tenant.Key, tenant.Key) {
	t.Helper()
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ct_items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tnA, err := tkString(p, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	tnB, err := tkString(p, "beta")
	if err != nil {
		t.Fatal(err)
	}
	for _, tn := range []tenant.Key{tnA, tnB} {
		const chunkSize = 50
		for start := 1; start <= rowCount; start += chunkSize {
			end := min(start+chunkSize-1, rowCount)
			var b strings.Builder
			b.WriteString("INSERT INTO ct_items (id, v) VALUES ")
			for i := start; i <= end; i++ {
				if i > start {
					b.WriteString(", ")
				}
				fmt.Fprintf(&b, "(%d, %d)", i, i)
			}
			if _, err := execData(p, t, tn, fencetoken.Digest{}, nil, step(b.String())); err != nil {
				t.Fatal(err)
			}
		}
	}
	f := &dmlWorkFixture{env: e}
	f.attach(p, 0)
	return f, tnA, tnB
}

func runSingleJobMeasured(t *testing.T, f *dmlWorkFixture, sql string, maxRows int) (processed uint64, reads dmlWorkReads, commits dmlWorkCommitCounts) {
	t.Helper()
	startRes, _, err := f.proc.StartJob(t.Context(), StartJobRequest{
		SQL: sql,
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("StartJob(%q): %v", sql, err)
	}
	jobID, err := ids.ParseJobID(startRes.JobID)
	if err != nil {
		t.Fatalf("ParseJobID(%q): %v", startRes.JobID, err)
	}
	f.storage.reset()
	f.adj.reset()
	coord := NewJobCoordinator(f.proc)
	for range 2000 {
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatalf("ListShardActiveDMLJobs: %v", err)
		}
		var task ActiveDMLTask
		found := false
		for _, cand := range tasks {
			if cand.JobID == jobID {
				task, found = cand, true
				break
			}
		}
		if !found {
			break
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, task, maxRows)
		if err != nil {
			t.Fatalf("ExecuteDMLChunk(%q): %v", sql, err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("ExecuteDMLChunk(%q) = %#v, want DMLChunkAdvanced", sql, out)
		}
		if adv.Done {
			processed = adv.ProcessedRows
			break
		}
	}
	if st := jobStateOf(t, f.proc, jobID); st != "SUCCEEDED" {
		t.Fatalf("job %s (%q) ended in %q, want SUCCEEDED", jobID, sql, st)
	}
	return processed, f.storage.counts(), f.adj.counts()
}

func jobStateOf(t *testing.T, p *Processor, jobID ids.JobID) string {
	t.Helper()
	var state string
	res := query(t, p, fmt.Sprintf("SELECT state FROM system.jobs WHERE id = '%s'", jobID))
	if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
		t.Fatalf("system.jobs lookup for %s returned %d rows, want 1", jobID, len(res.Rows))
	}
	state = res.Rows[0][0].AsString()
	return state
}

func TestWorkDMLJobPrimaryKeyRangeScan(t *testing.T) {
	sizes := workmeter.Sizes{Small: 40, Large: 400}
	const maxRows = 10

	cases := []struct {
		name     string
		sql      string
		wantRows uint64
	}{
		{"UpdatePKPoint", "UPDATE items SET note = 'u' WHERE id = 7", 1},
		{"UpdatePKRange", "UPDATE items SET note = 'r' WHERE id >= 7 AND id <= 9", 3},
		{"UpdatePKInAndSecondary", "UPDATE items SET note = 's' WHERE id IN (7, 8) AND v = 3", 1},
		{"DeletePKRange", "DELETE FROM items WHERE id >= 7 AND id <= 9", 3},
		{"InsertSelectPKRange", "INSERT INTO dst (id, v) SELECT id, v FROM items WHERE id >= 7 AND id <= 9", 3},
	}

	// 1 & 2 & 3. Cold runs on fresh Processors and stores per size.
	t.Run("cold", func(t *testing.T) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var pointSmall, pointLarge uint64
				workmeter.Check(t, "cursorKeys", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
					f := seedDMLWorkFixture(t, n)
					proc, reads, commits := runSingleJobMeasured(t, f, "START JOB "+tc.sql, maxRows)
					if proc != tc.wantRows {
						t.Fatalf("%s (n=%d): processed=%d, want %d", tc.name, n, proc, tc.wantRows)
					}
					if reads.cursorKeys == 0 || reads.pointGets == 0 {
						t.Fatalf("%s (n=%d): reads=%+v, want non-zero cursorKeys and pointGets", tc.name, n, reads)
					}
					if reads.subqueryReads != 0 {
						t.Fatalf("%s (n=%d): subqueryReads=%d, want 0", tc.name, n, reads.subqueryReads)
					}
					if commits.singleCommits != 1 {
						t.Fatalf("%s (n=%d): commits=%+v, want 1 single-partition commit", tc.name, n, commits)
					}
					if n == sizes.Small {
						pointSmall = reads.pointGets
					} else {
						pointLarge = reads.pointGets
					}
					t.Logf("%s cold n=%d: reads=%+v commits=%+v", tc.name, n, reads, commits)
					return reads.cursorKeys
				})
				if pointLarge > pointSmall+2 {
					t.Fatalf("%s pointGets: large=%d > small=%d + 2", tc.name, pointLarge, pointSmall)
				}
			})
		}

		// Subquery pullback reads: semiPlanner.chooseRange counts outer
		// candidates up to access.SemiNoLocalPullLimit + 1 (1025) through an
		// unrecorded scan before pulling back ref, so cursorKeys is bounded by
		// 1025 + matched rows even when the outer table exceeds 1025 rows, while
		// pointGets and subqueryReads stay flat.
		t.Run("UpdatePKSubquery", func(t *testing.T) {
			subSizes := workmeter.Sizes{Small: 40, Large: 1200}
			const pullLimitPlusOne = 1025
			var subSmall, subLarge uint64
			workmeter.Check(t, "pointGets", subSizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
				f := seedDMLWorkFixture(t, n)
				proc, reads, commits := runSingleJobMeasured(t, f, "START JOB UPDATE items SET note = 'q' WHERE id IN (SELECT id FROM ref)", maxRows)
				if proc != 2 || commits.singleCommits != 1 || reads.subqueryReads == 0 {
					t.Fatalf("UpdatePKSubquery (n=%d): proc=%d reads=%+v commits=%+v", n, proc, reads, commits)
				}
				if reads.cursorKeys > pullLimitPlusOne+2 {
					t.Fatalf("UpdatePKSubquery (n=%d): cursorKeys=%d exceeds %d (1025 + 2 matched)", n, reads.cursorKeys, pullLimitPlusOne+2)
				}
				if n == subSizes.Small {
					subSmall = reads.subqueryReads
				} else {
					subLarge = reads.subqueryReads
				}
				t.Logf("UpdatePKSubquery cold n=%d: reads=%+v commits=%+v", n, reads, commits)
				return reads.pointGets
			})
			if subLarge > subSmall+2 {
				t.Fatalf("UpdatePKSubquery subqueryReads: large=%d > small=%d + 2", subLarge, subSmall)
			}
		})
	})

	// Warmed fixtures with fresh job state across all 5 DML forms + cold mid-cursor resume probes.
	t.Run("warm_and_cold_resume", func(t *testing.T) {
		for _, tc := range cases {
			t.Run("warm_"+tc.name, func(t *testing.T) {
				fixtures := map[int]*dmlWorkFixture{
					sizes.Small: seedDMLWorkFixture(t, sizes.Small),
					sizes.Large: seedDMLWorkFixture(t, sizes.Large),
				}
				for _, n := range []int{sizes.Small, sizes.Large} {
					runSingleJobMeasured(t, fixtures[n], "START JOB UPDATE items SET note = 'warm' WHERE id = 7", maxRows)
				}
				var pointSmall, pointLarge uint64
				workmeter.Check(t, "warm cursorKeys", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
					proc, reads, commits := runSingleJobMeasured(t, fixtures[n], "START JOB "+tc.sql, maxRows)
					if proc != tc.wantRows || commits.singleCommits != 1 || reads.cursorKeys == 0 || reads.pointGets == 0 {
						t.Fatalf("warm %s n=%d: proc=%d reads=%+v commits=%+v", tc.name, n, proc, reads, commits)
					}
					if n == sizes.Small {
						pointSmall = reads.pointGets
					} else {
						pointLarge = reads.pointGets
					}
					return reads.cursorKeys
				})
				if pointLarge > pointSmall+2 {
					t.Fatalf("warm %s pointGets: large=%d > small=%d + 2", tc.name, pointLarge, pointSmall)
				}
			})
		}

		// Cold mid-cursor resume probe on a fresh Processor sharing the seeded store.
		workmeter.Check(t, "cold resume cursorKeys", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
			f := seedDMLWorkFixture(t, n)
			startRes, _, err := f.proc.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB UPDATE items SET note = 'r' WHERE id IN (7, 8, 9)",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			coord1 := NewJobCoordinator(f.proc)
			tasks, err := coord1.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
			if err != nil || len(tasks) != 1 {
				t.Fatalf("ListShardActiveDMLJobs = (%+v, %v)", tasks, err)
			}
			out1, err := coord1.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1)
			if err != nil {
				t.Fatal(err)
			}
			if adv, ok := out1.(DMLChunkAdvanced); !ok || adv.Done {
				t.Fatalf("chunk 1 = %#v, want non-terminal DMLChunkAdvanced", out1)
			}
			// Reopen a fresh Processor sharing the same journal and state machine.
			fresh := f.env.start(t, &fixedClock{t0})
			f.attach(fresh, tableIDOf(t, fresh, "ref"))
			f.storage.reset()
			f.adj.reset()
			coord2 := NewJobCoordinator(fresh)
			out2, err := coord2.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1)
			if err != nil {
				t.Fatal(err)
			}
			if adv, ok := out2.(DMLChunkAdvanced); !ok || adv.Done {
				t.Fatalf("cold resume chunk 2 = %#v, want non-terminal DMLChunkAdvanced", out2)
			}
			reads := f.storage.counts()
			if reads.cursorKeys == 0 || reads.pointGets == 0 {
				t.Fatalf("cold resume n=%d: zero reads %+v", n, reads)
			}
			if _, err := coord2.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1); err != nil {
				t.Fatal(err)
			}
			jobID, err := ids.ParseJobID(startRes.JobID)
			if err != nil {
				t.Fatal(err)
			}
			if st := jobStateOf(t, fresh, jobID); st != "SUCCEEDED" {
				t.Fatalf("cold resume job state = %q, want SUCCEEDED", st)
			}
			t.Logf("cold resume n=%d: reads=%+v", n, reads)
			return reads.cursorKeys
		})
	})

	// 4. Cross-tenant UPDATE with fixed tenant placement (2 matching tenants).
	t.Run("cross_tenant_update", func(t *testing.T) {
		var (
			ctReads   = map[int]dmlWorkReads{}
			ctCommits = map[int]dmlWorkCommitCounts{}
			ctMutated = map[int]uint64{}
		)
		workmeter.Check(t, "cross-tenant cursorKeys", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
			f, _, _ := seedCrossTenantDMLWorkFixture(t, n)
			startRes, _, err := f.proc.StartJob(t.Context(), StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE ct_items SET v = v + 1 WHERE id = 7",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := ids.ParseJobID(startRes.JobID)
			if err != nil {
				t.Fatal(err)
			}
			tableID := tableIDOf(t, f.proc, "ct_items")
			f.storage.reset()
			f.adj.reset()
			coord := NewJobCoordinator(f.proc)
			total := runCrossJobToCompletion(t, coord, shardmap.GlobalID, jobID, maxRows)
			if _, err := coord.FinalizeCrossTenantDMLJob(t.Context(), jobID, tableID, total); err != nil {
				t.Fatalf("FinalizeCrossTenantDMLJob: %v", err)
			}
			if st := jobStateOf(t, f.proc, jobID); st != "SUCCEEDED" {
				t.Fatalf("cross-tenant job state = %q, want SUCCEEDED", st)
			}
			reads := f.storage.counts()
			commits := f.adj.counts()
			ctReads[n] = reads
			ctCommits[n] = commits
			ctMutated[n] = total
			t.Logf("cross-tenant n=%d: mutated=%d reads=%+v commits=%+v", n, total, reads, commits)
			return reads.cursorKeys
		})
		if ctMutated[sizes.Small] != 2 || ctMutated[sizes.Large] != 2 {
			t.Fatalf("cross-tenant mutated = %+v, want 2 at both sizes", ctMutated)
		}
		if ctReads[sizes.Small].pointGets == 0 || ctReads[sizes.Large].pointGets > ctReads[sizes.Small].pointGets+2 {
			t.Fatalf("cross-tenant pointGets: small=%d large=%d, want >0 and Flat{Slack:2}", ctReads[sizes.Small].pointGets, ctReads[sizes.Large].pointGets)
		}
		if ctCommits[sizes.Small].bucketProgressCommits == 0 || ctCommits[sizes.Large].bucketProgressCommits > ctCommits[sizes.Small].bucketProgressCommits {
			t.Fatalf("cross-tenant bucketProgressCommits: small=%d large=%d, want >0 and Flat{Slack:0}", ctCommits[sizes.Small].bucketProgressCommits, ctCommits[sizes.Large].bucketProgressCommits)
		}
		if ctCommits[sizes.Small].metaFinalCommits != 1 || ctCommits[sizes.Large].metaFinalCommits != 1 {
			t.Fatalf("cross-tenant metaFinalCommits: small=%d large=%d, want 1 at both sizes", ctCommits[sizes.Small].metaFinalCommits, ctCommits[sizes.Large].metaFinalCommits)
		}
	})

	// 5. Negative controls proving falsifiability.
	t.Run("negative_controls", func(t *testing.T) {
		fS10 := seedDMLWorkFixture(t, sizes.Small)
		_, rS10, cS10 := runSingleJobMeasured(t, fS10, "START JOB UPDATE items SET note = 'x' WHERE v + 0 = 7", maxRows)
		fL10 := seedDMLWorkFixture(t, sizes.Large)
		_, rL10, cL10 := runSingleJobMeasured(t, fL10, "START JOB UPDATE items SET note = 'x' WHERE v + 0 = 7", maxRows)
		t.Logf("control maxRows=10: small=(reads=%+v commits=%+v) large=(reads=%+v commits=%+v)", rS10, cS10, rL10, cL10)
		if rL10.cursorKeys < 5*rS10.cursorKeys {
			t.Fatalf("control maxRows=10 cursorKeys: large=%d < 5 * small=%d", rL10.cursorKeys, rS10.cursorKeys)
		}
		if cL10.singleCommits < 5*cS10.singleCommits {
			t.Fatalf("control maxRows=10 commits: large=%d < 5 * small=%d", cL10.singleCommits, cS10.singleCommits)
		}

		fS1000 := seedDMLWorkFixture(t, sizes.Small)
		_, rS1000, cS1000 := runSingleJobMeasured(t, fS1000, "START JOB UPDATE items SET note = 'y' WHERE v + 0 = 7", 1000)
		fL1000 := seedDMLWorkFixture(t, sizes.Large)
		_, rL1000, cL1000 := runSingleJobMeasured(t, fL1000, "START JOB UPDATE items SET note = 'y' WHERE v + 0 = 7", 1000)
		t.Logf("control maxRows=1000: small=(reads=%+v commits=%+v) large=(reads=%+v commits=%+v)", rS1000, cS1000, rL1000, cL1000)
		if cS1000.singleCommits != 1 || cL1000.singleCommits != 1 {
			t.Fatalf("control maxRows=1000 commits: small=%d large=%d, want 1 and 1", cS1000.singleCommits, cL1000.singleCommits)
		}
		if rL1000.cursorKeys < 5*rS1000.cursorKeys {
			t.Fatalf("control maxRows=1000 cursorKeys: large=%d < 5 * small=%d", rL1000.cursorKeys, rS1000.cursorKeys)
		}
	})
}

func TestDMLJobMidSpanPauseResumeNarrowed(t *testing.T) {
	f := seedDMLWorkFixture(t, 40)
	startRes, _, err := f.proc.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE items SET v = v + 1 WHERE id >= 7 AND id <= 9",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := ids.ParseJobID(startRes.JobID)
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(f.proc)
	tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("ListShardActiveDMLJobs = (%+v, %v), want 1 task", tasks, err)
	}
	out1, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1)
	if err != nil {
		t.Fatal(err)
	}
	if adv, ok := out1.(DMLChunkAdvanced); !ok || adv.Done {
		t.Fatalf("chunk 1 = %#v, want non-terminal DMLChunkAdvanced", out1)
	}

	pRes, err := f.proc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || pRes.State != "PAUSED" {
		t.Fatalf("PAUSE JOB = (%+v, %v), want PAUSED", pRes, err)
	}
	if stopped, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1); err != nil {
		t.Fatalf("ExecuteDMLChunk while PAUSED: %v", err)
	} else if _, ok := stopped.(DMLChunkStopped); !ok {
		t.Fatalf("ExecuteDMLChunk while PAUSED = %#v, want DMLChunkStopped", stopped)
	}

	rRes, err := f.proc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || rRes.State != "RUNNING" {
		t.Fatalf("RESUME JOB = (%+v, %v), want RUNNING", rRes, err)
	}
	var done bool
	for range 10 {
		active, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatal(err)
		}
		if len(active) == 0 {
			break
		}
		out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, active[0], 1)
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("resumed chunk = %#v, want DMLChunkAdvanced", out)
		}
		if adv.Done {
			done = true
			break
		}
	}
	if !done {
		t.Fatal("job did not finish after RESUME JOB")
	}
	if st := jobStateOf(t, f.proc, jobID); st != "SUCCEEDED" {
		t.Fatalf("job state = %q, want SUCCEEDED", st)
	}
	rows := query(t, f.proc, "SELECT id, v FROM items WHERE id >= 6 AND id <= 10 ORDER BY id")
	want := [][2]int64{{6, 6}, {7, 4}, {8, 9}, {9, 10}, {10, 10}}
	if len(rows.Rows) != len(want) {
		t.Fatalf("rows len = %d, want %d", len(rows.Rows), len(want))
	}
	for i, w := range want {
		gotID, gotV := rows.Rows[i][0].AsInt64(), rows.Rows[i][1].AsInt64()
		if gotID != w[0] || gotV != w[1] {
			t.Fatalf("row %d = (%d, %d), want (%d, %d)", i, gotID, gotV, w[0], w[1])
		}
	}
}
