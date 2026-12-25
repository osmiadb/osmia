package check_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestJobSceneNamesAreUniqueDisjointAndCopied(t *testing.T) {
	srv := check.JobServerSceneNames()
	wantSrv := []string{
		testport.JobDDLCompleted,
		testport.JobDDLAborted,
		testport.JobStopBarrierAcked,
		testport.JobChunkBuiltAgain,
	}
	if !slices.Equal(srv, wantSrv) {
		t.Fatalf("JobServerSceneNames() = %v, want %v", srv, wantSrv)
	}
	origSrv := srv[0]
	srv[0] = "mutated"
	if got := check.JobServerSceneNames()[0]; got != origSrv {
		t.Fatalf("JobServerSceneNames() returned shared slice: got %q, want %q", got, origSrv)
	}

	comp := check.JobCompletionSceneNames()
	wantComp := slices.Concat(jobcheck.SceneNames(), []string{quiescecheck.SceneJobPauseChecked})
	if !slices.Equal(comp, wantComp) {
		t.Fatalf("JobCompletionSceneNames() = %v, want %v", comp, wantComp)
	}
	seen := map[string]string{}
	for _, n := range srv {
		if n == "" {
			t.Fatal("JobServerSceneNames() contains an empty name")
		}
		if prev, dup := seen[n]; dup {
			t.Fatalf("duplicate job server scene %q (%s)", n, prev)
		}
		seen[n] = "server"
	}
	for _, n := range comp {
		if n == "" {
			t.Fatal("JobCompletionSceneNames() contains an empty name")
		}
		if prev, dup := seen[n]; dup {
			t.Fatalf("scene %q appears in both %s and completion", n, prev)
		}
		seen[n] = "completion"
	}
	origComp := comp[0]
	comp[0] = "mutated"
	if got := check.JobCompletionSceneNames()[0]; got != origComp {
		t.Fatalf("JobCompletionSceneNames() returned shared slice: got %q, want %q", got, origComp)
	}
}

func TestBuildEpochCommitsOrdersJobProgressCleanupByPhysicalCommitOrder(t *testing.T) {
	var raw [ids.JobIDSize]byte
	raw[15] = 42
	jid, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	encode := func(lsn logentry.LSN, catVer logentry.LSN, muts ...logentry.Mutation) []byte {
		t.Helper()
		b, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, CatalogVersion: catVer, Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	jobPut := func(status jobfmt.JobStatus) logentry.TablePut {
		t.Helper()
		val, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "START JOB ALTER TABLE t ADD INDEX (v)",
			Status:        status,
			ProcessedRows: 0,
			StartedAt:     10,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: keyspace.JobKey(jid), Value: val}
	}
	progVal, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         jid,
		StopSeq:       0,
		ProcessedRows: 0,
		Cursor:        jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	progKey := keyspace.JobProgressKey(0, 0, jid)
	tblDesc := &catalog.Table{
		ID:              2,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     1,
		MaxConstraintID: 1,
		Columns:         []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}},
		PrimaryKey:      catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	tblBytes, err := catalog.EncodeDescriptor(tblDesc)
	if err != nil {
		t.Fatal(err)
	}
	tblPut := logentry.TablePut{Key: catalog.DescriptorKey(2), Value: tblBytes}
	regFrame := commitlog.FrameEntry{ShardID: shardmap.MetaID, LSN: 1, Data: encode(1, 0, tblPut, jobPut(jobfmt.StatusRunning{}))}
	syncFrame := commitlog.FrameEntry{ShardID: shardmap.GlobalID, LSN: 1, Data: encode(1, 1, tblPut)}
	chunkFrame := commitlog.FrameEntry{ShardID: shardmap.GlobalID, LSN: 2, Data: encode(2, 1, logentry.TablePut{Key: progKey, Value: progVal})}
	termFrame := commitlog.FrameEntry{ShardID: shardmap.MetaID, LSN: 2, Data: encode(2, 1, tblPut, jobPut(jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(20)}))}
	cleanFrame := commitlog.FrameEntry{ShardID: shardmap.GlobalID, LSN: 3, Data: encode(3, 1, logentry.TableDelete{Key: progKey})}

	// Legitimate sweep: termFrame physically precedes cleanFrame even though Global's CatalogVersion is still 1.
	commitsOK, shardOfOK, _, _, err := check.BuildEpochCommits([]commitlog.FrameEntry{regFrame, syncFrame, chunkFrame, termFrame, cleanFrame})
	if err != nil {
		t.Fatal(err)
	}
	tcOK, err := check.CheckRunTransactions(nil, commitsOK, shardOfOK, nil, nil, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range tcOK.Violations() {
		if strings.Contains(v.Message, "job progress cleanup deleted 0x27") {
			t.Fatalf("unexpected false-positive TX-2 violation on legitimate post-finalize sweep: %s", v.Message)
		}
	}

	// Premature sweep bug: cleanFrame physically precedes termFrame and MUST still trigger TX-2.
	commitsBad, shardOfBad, _, _, err := check.BuildEpochCommits([]commitlog.FrameEntry{regFrame, syncFrame, chunkFrame, cleanFrame, termFrame})
	if err != nil {
		t.Fatal(err)
	}
	tcBad, err := check.CheckRunTransactions(nil, commitsBad, shardOfBad, nil, nil, sqlmodel.DefaultTenantLayout())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, v := range tcBad.Violations() {
		if v.Invariant == "TX-2" && strings.Contains(v.Message, "job progress cleanup deleted 0x27 for non-terminal job") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("premature cleanup before Meta terminal commit escaped TX-2; got violations: %+v", tcBad.Violations())
	}
}
