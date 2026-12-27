package jobcheck

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestPassedRowsAreNotWaived(t *testing.T) {
	const tt = ids.TenantTypeID(7)
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000320")
	if err != nil {
		t.Fatal(err)
	}
	ktA := keyspace.ForTenant(tt, "a")
	bA := ktA.Bucket()
	pk := func(b byte) []byte { return []byte{0x80, 0, 0, 0, 0, 0, 0, b} }
	row1, err := codec.TableRowKeyFromPK(12, ktA, pk(1))
	if err != nil {
		t.Fatal(err)
	}
	row3, err := codec.TableRowKeyFromPK(12, ktA, pk(3))
	if err != nil {
		t.Fatal(err)
	}
	// Find a tenant ID in a strictly higher bucket than bA and a tenant ID
	// ordered after "a" within bA (or any higher bucket).
	var laterBucketRow []byte
	for i := range 10000 {
		cand := keyspace.ForTenant(tt, string([]byte{'z', byte('a' + i%26), byte('a' + (i/26)%26), byte('a' + (i/676)%26)}))
		if cand.Bucket() > bA {
			laterBucketRow, err = codec.TableRowKeyFromPK(12, cand, pk(1))
			if err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if len(laterBucketRow) == 0 {
		t.Fatal("could not find a tenant in a bucket after tenant a")
	}

	cases := []struct {
		name      string
		sp        ShardJobProgress
		checkRow  []byte
		wantWaive bool
	}{
		{
			name: "older form, row 1 passed",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("a"), PrimaryKey: pk(2)},
				}}},
			},
			checkRow:  row1,
			wantWaive: false,
		},
		{
			name: "older form, row 3 ahead",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("a"), PrimaryKey: pk(2)},
				}}},
			},
			checkRow:  row3,
			wantWaive: true,
		},
		{
			name: "new form with 0x2b, row 1 passed",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("a"), PrimaryKey: nil},
				}}},
				RowCursors: []RowCursorEntry{{TenantTypeID: tt, TenantID: "a", Cursor: jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: pk(2)}}},
			},
			checkRow:  row1,
			wantWaive: false,
		},
		{
			name: "new form with 0x2b, row 3 ahead",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("a"), PrimaryKey: nil},
				}}},
				RowCursors: []RowCursorEntry{{TenantTypeID: tt, TenantID: "a", Cursor: jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: pk(2)}}},
			},
			checkRow:  row3,
			wantWaive: true,
		},
		{
			name: "new form missing 0x2b, row 1 not waived",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("a"), PrimaryKey: nil},
				}}},
			},
			checkRow:  row1,
			wantWaive: false,
		},
		{
			name: "new form tenant a done, row 1 not waived",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterTenant{TenantID: "a"},
				}}},
			},
			checkRow:  row1,
			wantWaive: false,
		},
		{
			name: "new form tenant a done, later bucket waived",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterTenant{TenantID: "a"},
				}}},
			},
			checkRow:  laterBucketRow,
			wantWaive: true,
		},
		{
			name: "new form bucket done < 1023, row 1 not waived",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorBucketDone{ThroughBucket: bA},
				}}},
			},
			checkRow:  row1,
			wantWaive: false,
		},
		{
			name: "new form bucket done < 1023, later bucket waived",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{{Bucket: bA, Progress: jobfmt.JobProgress{
					JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorBucketDone{ThroughBucket: bA},
				}}},
			},
			checkRow:  laterBucketRow,
			wantWaive: true,
		},
		{
			name: "multi-bucket preserves passed bucket even when later bucket exists",
			sp: ShardJobProgress{
				Buckets: []BucketProgress{
					{Bucket: 0, Progress: jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorBucketDone{ThroughBucket: bA}}},
					{Bucket: bA + 1, Progress: jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}}},
				},
			},
			checkRow:  row1,
			wantWaive: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := PendingExceptions{
				tableID:      12,
				tenantTypeID: tt,
				indexes: map[catalog.IndexID]pendingElem{
					1: {stage: catalog.StageWriteOnly, progress: map[ids.ShardID]ShardJobProgress{"shard_1": tc.sp}},
				},
			}
			if got := p.MayLackIndex(1, "shard_1", tc.checkRow); got != tc.wantWaive {
				t.Fatalf("MayLackIndex = %v, want %v", got, tc.wantWaive)
			}
		})
	}
}

func TestExtractShardProgressPreservesAllBucketsAndRowCursors(t *testing.T) {
	const tt = ids.TenantTypeID(7)
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000321")
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspace.ForTenant(tt, "a")
	bA := kt.Bucket()
	otherB := uint16(0)
	if bA == 0 {
		otherB = 1
	}
	p1, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorBucketDone{ThroughBucket: otherB}})
	if err != nil {
		t.Fatal(err)
	}
	p2, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: jid, StopSeq: 0, ProcessedRows: 0, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("a"), PrimaryKey: nil}})
	if err != nil {
		t.Fatal(err)
	}
	ck, err := keyspace.JobRowCursorKey(kt, jid)
	if err != nil {
		t.Fatal(err)
	}
	cv, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 0, PrimaryKey: []byte{0x80, 0, 0, 0, 0, 0, 0, 2}})
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]string{
		string(keyspace.JobProgressKey(tt, otherB, jid)): string(p1),
		string(keyspace.JobProgressKey(tt, bA, jid)):     string(p2),
		string(ck): string(cv),
	}
	got, err := ExtractShardProgress(tables)
	if err != nil {
		t.Fatal(err)
	}
	sp, ok := got[jid]
	if !ok {
		t.Fatalf("missing job %s in extracted progress", jid)
	}
	if len(sp.Buckets) != 2 || len(sp.RowCursors) != 1 {
		t.Fatalf("extracted buckets=%d rowCursors=%d, want 2 and 1", len(sp.Buckets), len(sp.RowCursors))
	}
	row1, err := codec.TableRowKeyFromPK(12, kt, []byte{0x80, 0, 0, 0, 0, 0, 0, 1})
	if err != nil {
		t.Fatal(err)
	}
	p := PendingExceptions{
		tableID:      12,
		tenantTypeID: tt,
		indexes: map[catalog.IndexID]pendingElem{
			1: {stage: catalog.StageWriteOnly, progress: map[ids.ShardID]ShardJobProgress{"shard_1": sp}},
		},
	}
	if p.MayLackIndex(1, "shard_1", row1) {
		t.Fatal("row 1 before 0x2b cursor was waived after ExtractShardProgress")
	}
}

func TestPendingExceptionsDeleteHook(t *testing.T) {
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000322")
	if err != nil {
		t.Fatal(err)
	}
	base := &catalog.Table{
		ID:              10,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     1,
		MaxConstraintID: 1,
		Columns:         []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}},
		PrimaryKey:      catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	if _, err := catalog.AddOnDeleteEmit(base, catalog.OnDeleteEmit{
		Name:   "h_wo",
		Target: catalog.QueueTarget{ID: 20},
		Stage:  catalog.StageWriteOnly,
	}); err != nil {
		t.Fatal(err)
	}

	// Orphan StageWriteOnly delete hook with no PendingDDL must report TX-5.
	pe, vs := PendingExceptionsWithProgress(base, nil, nil, false)
	if pe.HasDeleteHook(1) {
		t.Fatal("orphan delete hook reported HasDeleteHook(1) = true")
	}
	if len(vs) != 1 || vs[0].Invariant != "TX-5" {
		t.Fatalf("orphan delete hook violations = %+v, want 1 TX-5 violation", vs)
	}

	// Matching unfinished PendingAddOnDelete must pass with 0 violations.
	withPending := base.Clone()
	withPending.PendingDDL = []catalog.PendingDDL{catalog.PendingAddOnDelete{
		Header: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly},
		HookID: 1,
	}}
	pe, vs = PendingExceptionsWithProgress(withPending, nil, nil, false)
	if !pe.HasDeleteHook(1) {
		t.Fatal("pending delete hook reported HasDeleteHook(1) = false")
	}
	if len(vs) != 0 {
		t.Fatalf("pending delete hook violations = %+v, want none", vs)
	}
}
