package backup

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

type pendingIdxSpec struct {
	jobID   ids.JobID
	indexID uint32
	colID   uint32
	stage   internalv1.SchemaStage
	stopSeq uint64
	paused  bool
}

func encodeTestPendingTableDesc(t *testing.T, tableID ids.ObjectID, pending []pendingIdxSpec) []byte {
	t.Helper()
	var indexes []*internalv1.IndexDescriptor
	var pd []*internalv1.PendingDdl
	for _, p := range pending {
		jb := p.jobID.Bytes()
		indexes = append(indexes, &internalv1.IndexDescriptor{
			IndexId:    p.indexID,
			ColumnId:   p.colID,
			KeyVersion: uint32(catalog.KeyVersion1),
			Stage:      p.stage,
		})
		pd = append(pd, &internalv1.PendingDdl{
			JobId:   jb[:],
			Stage:   p.stage,
			StopSeq: p.stopSeq,
			Paused:  p.paused,
			Op: &internalv1.PendingDdl_AddIndex{
				AddIndex: &internalv1.PendingAddIndex{IndexId: p.indexID},
			},
		})
	}
	int64Type := func() *internalv1.ColumnType {
		return &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_INT64}
	}
	raw, err := proto.Marshal(&internalv1.Descriptor{
		Kind: &internalv1.Descriptor_Table{
			Table: &internalv1.TableDescriptor{
				Columns: []*internalv1.ColumnDescriptor{
					{Id: 1, Name: "id", Type: int64Type()},
					{Id: 2, Name: "k1", Type: int64Type()},
					{Id: 3, Name: "k2", Type: int64Type()},
				},
				PrimaryKey:      &internalv1.PrimaryKeyDescriptor{ConstraintId: 1, Name: "pk", ColumnIds: []uint32{1}},
				KeyVersion:      uint32(catalog.KeyVersion1),
				MaxColumnId:     3,
				MaxConstraintId: 1,
				MaxIndexId:      uint32(len(pending)),
				Indexes:         indexes,
				PendingDdl:      pd,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor(%d): %v", tableID, err)
	}
	out, err := catalog.EncodeDescriptor(dec)
	if err != nil {
		t.Fatalf("EncodeDescriptor(%d): %v", tableID, err)
	}
	return out
}

func makeTestDDLJobRecord(t *testing.T, idHex string, tableID ids.ObjectID, status jobfmt.JobStatus, startedAt ids.EpochMicros, stopSeq uint64) (jobfmt.JobRecord, []byte) {
	t.Helper()
	jid, err := ids.ParseJobID(idHex)
	if err != nil {
		t.Fatal(err)
	}
	rec := jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: 7,
		StartedAt:     startedAt,
		StopSeq:       stopSeq,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      nil,
			Credential: jobfmt.NoCredential{},
		},
		Spec: jobfmt.DDLJobSpec{
			NamespaceID:    catalog.PublicID,
			TableID:        tableID,
			CatalogVersion: 1,
		},
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	return rec, enc
}

type fixupFixedClock struct{ now time.Time }

func (c fixupFixedClock) WallNow() clock.Wall { return clock.WallOf(c.now) }
func (c fixupFixedClock) MonoNow() clock.Mono { return clock.MonoFromElapsed(0) }
