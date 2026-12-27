package node

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

type kvFileState struct {
	isValue atomic.Bool
}

type cellCostFS struct {
	base             vfs.FS
	walPrefix        string
	mu               sync.Mutex
	tmpFiles         map[string]*kvFileState
	walBytes         atomic.Int64
	valueFileCreates atomic.Int64
	valueFileOpens   atomic.Int64
	valueFileReads   atomic.Int64
}

func newCellCostFS(base vfs.FS, dir string) *cellCostFS {
	return &cellCostFS{
		base:      base,
		walPrefix: filepath.ToSlash(filepath.Clean(filepath.Join(dir, WALDir))) + "/",
		tmpFiles:  make(map[string]*kvFileState),
	}
}

func (c *cellCostFS) reset() {
	c.walBytes.Store(0)
	c.valueFileCreates.Store(0)
	c.valueFileOpens.Store(0)
	c.valueFileReads.Store(0)
}

func (c *cellCostFS) isWALPath(name string) bool {
	return strings.HasPrefix(filepath.ToSlash(filepath.Clean(name)), c.walPrefix)
}

func isValueFilePath(name string) bool {
	return strings.HasSuffix(filepath.ToSlash(filepath.Clean(name)), ".value")
}

func (c *cellCostFS) wrap(f vfs.File, isWAL bool, st *kvFileState) vfs.File {
	if !isWAL && st == nil {
		return f
	}
	return &vfstest.HookFile{
		Base: f,
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			n, err := base.Write(p)
			if isWAL && n > 0 {
				c.walBytes.Add(int64(n))
			}
			return n, err
		},
		OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
			n, err := base.WriteAt(p, off)
			if isWAL && n > 0 {
				c.walBytes.Add(int64(n))
			}
			return n, err
		},
		OnRead: func(base vfs.File, p []byte) (int, error) {
			n, err := base.Read(p)
			if st != nil && st.isValue.Load() && n > 0 {
				c.valueFileReads.Add(int64(n))
			}
			return n, err
		},
		OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
			n, err := base.ReadAt(p, off)
			if st != nil && st.isValue.Load() && n > 0 {
				c.valueFileReads.Add(int64(n))
			}
			return n, err
		},
	}
}

func (c *cellCostFS) fs() vfs.FS {
	return &vfstest.HookFS{
		Base: c.base,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			if err != nil {
				return nil, err
			}
			clean := filepath.ToSlash(filepath.Clean(name))
			var st *kvFileState
			if isValueFilePath(clean) {
				st = &kvFileState{}
				st.isValue.Store(true)
				c.valueFileCreates.Add(1)
			} else if strings.HasSuffix(clean, ".tmp") {
				st = &kvFileState{}
				c.mu.Lock()
				c.tmpFiles[clean] = st
				c.mu.Unlock()
			}
			return c.wrap(f, c.isWALPath(clean), st), nil
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if err := base.Rename(oldname, newname); err != nil {
				return err
			}
			cleanOld := filepath.ToSlash(filepath.Clean(oldname))
			cleanNew := filepath.ToSlash(filepath.Clean(newname))
			c.mu.Lock()
			st := c.tmpFiles[cleanOld]
			delete(c.tmpFiles, cleanOld)
			c.mu.Unlock()
			if isValueFilePath(cleanNew) {
				c.valueFileCreates.Add(1)
				if st != nil {
					st.isValue.Store(true)
				}
			}
			return nil
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			if err != nil {
				return nil, err
			}
			clean := filepath.ToSlash(filepath.Clean(name))
			var st *kvFileState
			if isValueFilePath(clean) {
				st = &kvFileState{}
				st.isValue.Store(true)
				c.valueFileOpens.Add(1)
			}
			return c.wrap(f, c.isWALPath(clean), st), nil
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			if err != nil {
				return nil, err
			}
			clean := filepath.ToSlash(filepath.Clean(name))
			var st *kvFileState
			if isValueFilePath(clean) {
				st = &kvFileState{}
				st.isValue.Store(true)
			}
			return c.wrap(f, c.isWALPath(clean), st), nil
		},
	}
}

func openCellCostNode(t *testing.T) (*Node, *queryprocessor.Processor, *cellCostFS, *clock.Virtual) {
	t.Helper()
	testport.SetSmallThresholds(false)
	h, _, codes := testHalter()
	cost := newCellCostFS(vfs.NewMem(), "data")
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	vc := clock.NewVirtual(clock.Real{})
	n, err := Open(withExecutor(t, Options{
		FS:      cost.fs(),
		Dir:     "data",
		Clock:   vc,
		Stop:    h.Stop,
		Metrics: reg,
	}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	})
	return n, p, cost, vc
}

func cellKVStats(t *testing.T, sh *shardUnit) kv.EngineStats {
	t.Helper()
	store, _ := sh.machine.Layers()
	if store == nil {
		t.Fatalf("shard %s has nil KV store", sh.id)
	}
	st, err := store.Stats()
	if err != nil {
		t.Fatalf("Stats(%s): %v", sh.id, err)
	}
	return st
}

func cellParam(v types.Value) queryprocessor.ParamSlot {
	return queryprocessor.ParamSlot{State: queryprocessor.ParamValue, Value: v}
}

func TestCellUpdateSmallColumnWritesUnder1KiBAndNoValueFile(t *testing.T) {
	n, p, cost, _ := openCellCostNode(t)
	if err := ddlOn(t.Context(), p, "CREATE TABLE big_cell (id INT64, note INT64, big BYTES, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("M"), 1<<20)
	// Insert 9 rows of 1 MiB so the row_cell group exceeds ValueSplitMin (8 MiB)
	// and flushes into real .value files on checkpoint.
	for id := int64(1); id <= 9; id++ {
		if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
			{
				SQL:    "INSERT INTO big_cell (id, note, big) VALUES ($p1, 1, $p2)",
				Params: queryprocessor.ParamMap{"p1": cellParam(types.Int64Value(id)), "p2": cellParam(types.BytesValue(string(payload)))},
			},
		}, nil, nil); err != nil {
			t.Fatalf("INSERT 1 MiB row %d: %v", id, err)
		}
	}
	if err := n.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after INSERT: %v", err)
	}
	n.o.Executor.RunUntilQuiet()

	flushIdx := slices.Index(kv.StepKindNames[:], "flush")
	if flushIdx < 0 {
		t.Fatalf("missing flush step in %v", kv.StepKindNames)
	}
	before := cellKVStats(t, n.global)
	if cost.valueFileCreates.Load() == 0 || before.ValueFiles == 0 {
		t.Fatalf("precondition failed: expected 1 MiB insert to flush a value file (creates=%d valueFiles=%d)", cost.valueFileCreates.Load(), before.ValueFiles)
	}

	cost.reset()
	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "UPDATE big_cell SET note = 2 WHERE id = 1"},
	}, nil, nil); err != nil {
		t.Fatalf("UPDATE small column: %v", err)
	}
	waitTestShardApplied(t, n.global, n.global.log.CommittedLSN())
	if err := n.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after UPDATE: %v", err)
	}
	n.o.Executor.RunUntilQuiet()

	walBytes := cost.walBytes.Load()
	newValFiles := cost.valueFileCreates.Load()
	after := cellKVStats(t, n.global)
	flushBytes := after.StepBytes[flushIdx] - before.StepBytes[flushIdx]
	t.Logf("small-column UPDATE on 1 MiB row: walBytes=%d flushBytes=%d newValFiles=%d valueFiles=%d->%d",
		walBytes, flushBytes, newValFiles, before.ValueFiles, after.ValueFiles)

	if walBytes == 0 || walBytes >= 1024 {
		t.Fatalf("small-column UPDATE wrote %d CommitLog bytes, want 0 < bytes < 1024", walBytes)
	}
	if newValFiles != 0 {
		t.Fatalf("small-column UPDATE created %d value files, want 0", newValFiles)
	}
	if after.ValueFiles != before.ValueFiles {
		t.Fatalf("small-column UPDATE changed ValueFiles from %d to %d, want no change", before.ValueFiles, after.ValueFiles)
	}

	res, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "SELECT note, big FROM big_cell WHERE id = 1"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("SELECT after UPDATE: %v", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 {
		t.Fatalf("SELECT rows = %+v, want 1 row", res)
	}
	if got := res[0].Rows[0][0].AsInt64(); got != 2 {
		t.Fatalf("note = %d, want 2", got)
	}
	if got := res[0].Rows[0][1].AsBytes(); got != string(payload) {
		t.Fatalf("big payload len = %d, want %d with identical bytes", len(got), len(payload))
	}
}

func TestCellSelectSmallColumnZeroValueFileReadsAndL0Merge(t *testing.T) {
	n, p, cost, vc := openCellCostNode(t)
	if err := ddlOn(t.Context(), p, "CREATE TABLE blob1k (id INT64, small INT64, big BYTES, PRIMARY KEY (id))"); err != nil {
		t.Fatal(err)
	}

	const (
		totalRows = 1000
		firstRun  = 512 // 512 * 16 KiB = 8 MiB (meets ValueSplitMin on flush)
		blobSize  = 16 << 10
	)
	pad := bytes.Repeat([]byte("Q"), blobSize-16)
	makeBlob := func(id int) []byte {
		return fmt.Appendf(nil, "row-%011d-%s", id, pad)
	}

	insertRange := func(lo, hi int) {
		t.Helper()
		const batch = 50
		for start := lo; start < hi; start += batch {
			end := min(start+batch, hi)
			steps := make([]queryprocessor.Step, 0, end-start)
			for i := start; i < end; i++ {
				b := makeBlob(i + 1)
				steps = append(steps, queryprocessor.Step{
					SQL: "INSERT INTO blob1k (id, small, big) VALUES ($p1, $p2, $p3)",
					Params: queryprocessor.ParamMap{
						"p1": cellParam(types.Int64Value(int64(i + 1))),
						"p2": cellParam(types.Int64Value(int64(i + 1))),
						"p3": cellParam(types.BytesValue(string(b))),
					},
				})
			}
			if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
				t.Fatalf("INSERT rows [%d, %d): %v", start+1, end, err)
			}
		}
		waitTestShardApplied(t, n.global, n.global.log.CommittedLSN())
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()
	}

	insertRange(0, firstRun)
	insertRange(firstRun, totalRows)
	backgroundtest.RunFor(t, n.o.Executor, vc, 2*time.Second)

	flushIdx := slices.Index(kv.StepKindNames[:], "flush")
	l0Idx := slices.Index(kv.StepKindNames[:], "level0_merge")
	if flushIdx < 0 || l0Idx < 0 {
		t.Fatalf("missing flush/level0_merge steps in %v", kv.StepKindNames)
	}
	st := cellKVStats(t, n.global)
	t.Logf("1000 x 16 KiB inserts: flushBytes=%d l0MergeBytes=%d dataFiles=%d valueFiles=%d level0Runs=%d mergePending=%d valueFileCreates=%d",
		st.StepBytes[flushIdx], st.StepBytes[l0Idx], st.DataFiles, st.ValueFiles, st.Level0Runs, st.MergePendingBytes, cost.valueFileCreates.Load())
	if st.ValueFiles == 0 || cost.valueFileCreates.Load() == 0 {
		t.Fatalf("precondition failed: expected 16 KiB blobs in value files (valueFiles=%d creates=%d)", st.ValueFiles, cost.valueFileCreates.Load())
	}

	cost.reset()
	var rows collectRows
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT small FROM blob1k", nil, &rows); err != nil {
		t.Fatalf("SELECT small FROM blob1k: %v", err)
	}
	var sum int64
	for _, r := range rows.rows {
		sum += r[0].AsInt64()
	}
	wantSum := int64(totalRows * (totalRows + 1) / 2)
	if len(rows.rows) != totalRows || sum != wantSum {
		t.Fatalf("SELECT small got count=%d sum=%d, want count=%d sum=%d", len(rows.rows), sum, totalRows, wantSum)
	}
	opens := cost.valueFileOpens.Load()
	reads := cost.valueFileReads.Load()
	if opens != 0 || reads != 0 {
		t.Fatalf("SELECT small across 1000 x 16 KiB rows performed valueFileOpens=%d valueFileReads=%d, want 0", opens, reads)
	}

	// Positive control: reading the blob column must read from a value file.
	res, err := p.ExecuteTx(t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "SELECT big FROM blob1k WHERE id = 1"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("SELECT big control: %v", err)
	}
	if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].AsBytes() != string(makeBlob(1)) {
		t.Fatalf("SELECT big control payload mismatch")
	}
	if cost.valueFileReads.Load() == 0 {
		t.Fatalf("positive control SELECT big performed 0 value-file reads, expected > 0")
	}
}
