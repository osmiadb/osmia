package txmodel

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestClassifyJobCommitRejectsDMLProgressChunk(t *testing.T) {
	var raw [ids.JobIDSize]byte
	raw[15] = 0x77
	jid, err := ids.JobIDFromBytes(raw[:])
	if err != nil {
		t.Fatal(err)
	}
	m := NewModel(sqlmodel.DefaultTenantLayout())
	m.jobRecords[jid] = jobfmt.JobRecord{
		ID:            jid,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     10,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(catalog.PublicID)),
			TargetTableID:     10,
			FrozenNow:         100,
		},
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
	ch := NewEntryChanges()
	ch.JobProgress = []logentry.Mutation{
		logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: progVal},
	}
	if jc, ok := ClassifyJobCommit(m, opt.Some(ids.ShardID(shardmap.GlobalID)), opt.None[ids.Stamp](), ch); ok {
		t.Fatalf("ClassifyJobCommit classified DML job progress as %T, want (nil, false)", jc)
	}
}
