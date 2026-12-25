package node

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestReportChunkErrorWritesADebugLine(t *testing.T) {
	var log bytes.Buffer
	reportChunkError(logging.New(&log, slog.LevelDebug))(t.Context(), shardmap.GlobalID, ids.JobID{}, errors.New("secret value"))
	line := log.String()
	for _, want := range []string{`"level":"debug"`, "backfill chunk failed", string(shardmap.GlobalID), ids.JobID{}.String(), "*errors.errorString"} {
		if !strings.Contains(line, want) {
			t.Fatalf("line %q does not have %q", line, want)
		}
	}
	if strings.Contains(line, "secret value") {
		t.Fatalf("line %q has the text of an untyped error", line)
	}
	reportChunkError(nil)(t.Context(), shardmap.GlobalID, ids.JobID{}, errors.New("no logger"))
}

// The backfill of a SHARED table adds index entries to the data of the SHARED
// tables, so it ends at their limit.
func TestBackfillOfASharedTableStopsAtTheSharedDataLimit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, p := openRefNode(t, dir, 0)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id)) SHARED")
	mustRun(t, p, tenant.Key{}, "INSERT INTO plans (id, name) VALUES (1, 'aaaa')")
	size := n.ref.Root().Bytes
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	n, p = openRefNode(t, dir, size)
	defer func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	// Pause background tasks so the runner does not advance or fail the job
	// before the manual chunk execution below.
	pauseBackgroundTasks(n.o.Executor)
	coord := queryprocessor.NewJobCoordinator(p)
	res, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
		SQL: "START JOB ALTER TABLE plans ADD INDEX (name)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = (%v, %v), want 1", jobs, err)
	}
	promoted, err := coord.PromoteDDLJob(t.Context(), jid, jobs[0].Spec.TableID, catalog.StageDeleteOnly)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), promoted.CatalogVersion); err != nil {
		t.Fatal(err)
	}
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%v, %v), want 1", tasks, err)
	}
	out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobs[0].Record.Owner, queryprocessor.BackfillMaxRows, false)
	if failed, ok := out.(queryprocessor.ChunkFailed); err != nil || !ok || failed.Reason != reasons.SizeLimitExceeded {
		t.Fatalf("chunk = (%T %+v, %v), want ChunkFailed{SIZE_LIMIT_EXCEEDED}", out, out, err)
	}
}
