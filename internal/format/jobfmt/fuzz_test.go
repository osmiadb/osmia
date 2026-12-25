package jobfmt_test

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzDecodeJobRecord(f *testing.F) {
	rec := jobfmt.JobRecord{
		ID:        mustJobID(f, "019512ef-0000-7000-8000-000000000044"),
		Statement: "START JOB ALTER TABLE public.t ADD INDEX (c)",
		Status: jobfmt.StatusFailed{
			FinishedAt: opt.Some(ids.EpochMicros(200)),
			Failure:    jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
		},
		ProcessedRows: 12,
		StartedAt:     ids.EpochMicros(100),
		StopSeq:       7,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginMigration{Version: 3},
			Roles:      []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(1)), Name: "admin"}},
			Credential: jobfmt.JWTCredential{IssuerName: "idp", Subject: "sub-1"},
		},
		Spec: jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3},
	}
	seed, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Add([]byte{0x0a, 0x10})
	f.Fuzz(func(t *testing.T, data []byte) {
		var got jobfmt.JobRecord
		var decErr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			got, decErr = jobfmt.DecodeJobRecord(data)
		})
		if decErr != nil {
			return
		}
		if got.ID.IsZero() {
			t.Fatal("DecodeJobRecord returned zero JobID")
		}
		again, err := jobfmt.EncodeJobRecord(got)
		if err != nil {
			t.Fatalf("EncodeJobRecord of decoded value failed: %v", err)
		}
		rt, err := jobfmt.DecodeJobRecord(again)
		if err != nil {
			t.Fatalf("re-DecodeJobRecord failed: %v", err)
		}
		again2, err := jobfmt.EncodeJobRecord(rt)
		if err != nil || !bytes.Equal(again, again2) {
			t.Fatalf("re-encode not deterministic: err=%v len=%d vs %d", err, len(again), len(again2))
		}
	})
}

func FuzzDecodeJobProgress(f *testing.F) {
	id := mustJobID(f, "019512ef-0000-7000-8000-000000000055")
	for _, p := range []jobfmt.JobProgress{
		{JobID: id, StopSeq: 1, ProcessedRows: 0, Cursor: jobfmt.CursorNotStarted{}},
		{JobID: id, StopSeq: 2, ProcessedRows: 5, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("t1"), PrimaryKey: []byte{1, 2, 3}}},
		{JobID: id, StopSeq: 3, ProcessedRows: 6, Cursor: jobfmt.CursorAfterTenant{TenantID: "t1"}},
		{JobID: id, StopSeq: 4, ProcessedRows: 7, Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}},
	} {
		b, err := jobfmt.EncodeJobProgress(p)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Add([]byte{0x0a, 0x01, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		var got jobfmt.JobProgress
		var decErr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			got, decErr = jobfmt.DecodeJobProgress(data)
		})
		if decErr != nil {
			return
		}
		if got.JobID.IsZero() {
			t.Fatal("DecodeJobProgress returned zero JobID")
		}
		again, err := jobfmt.EncodeJobProgress(got)
		if err != nil {
			t.Fatalf("EncodeJobProgress of decoded value failed: %v", err)
		}
		rt, err := jobfmt.DecodeJobProgress(again)
		if err != nil {
			t.Fatalf("re-DecodeJobProgress failed: %v", err)
		}
		again2, err := jobfmt.EncodeJobProgress(rt)
		if err != nil || !bytes.Equal(again, again2) {
			t.Fatalf("re-encode not deterministic: err=%v len=%d vs %d", err, len(again), len(again2))
		}
	})
}

func FuzzDecodeJobRecordSummary(f *testing.F) {
	rec := jobfmt.JobRecord{
		ID:        mustJobID(f, "019512ef-0000-7000-8000-000000000044"),
		Statement: "START JOB ALTER TABLE public.t ADD INDEX (c)",
		Status: jobfmt.StatusFailed{
			FinishedAt: opt.Some(ids.EpochMicros(200)),
			Failure:    jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
		},
		ProcessedRows: 12,
		StartedAt:     ids.EpochMicros(100),
		StopSeq:       7,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginMigration{Version: 3},
			Roles:      []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(1)), Name: "admin"}},
			Credential: jobfmt.JWTCredential{IssuerName: "idp", Subject: "sub-1"},
		},
		Spec: jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3},
	}
	seed, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Add([]byte{0x0a, 0x10})
	f.Fuzz(func(t *testing.T, data []byte) {
		var sum jobfmt.JobRecordSummary
		var sumErr error
		fuzzcheck.AllocPerByte(t, len(data), 16, func() {
			sum, sumErr = jobfmt.DecodeJobRecordSummary(data)
		})
		full, fullErr := jobfmt.DecodeJobRecord(data)
		if fullErr == nil {
			if sumErr != nil {
				t.Fatalf("DecodeJobRecordSummary failed (%v) where DecodeJobRecord succeeded", sumErr)
			}
			if sum.ID != full.ID || sum.State != full.State() || sum.Kind != full.Spec.Kind() {
				t.Fatalf("summary %+v mismatches full record id=%s state=%s kind=%s", sum, full.ID, full.State(), full.Spec.Kind())
			}
			var wantFin opt.Val[ids.EpochMicros]
			switch st := full.Status.(type) {
			case jobfmt.StatusSucceeded:
				wantFin = opt.Some(st.FinishedAt)
			case jobfmt.StatusKilled:
				wantFin = opt.Some(st.FinishedAt)
			case jobfmt.StatusFailed:
				wantFin = st.FinishedAt
			}
			if sum.FinishedAt != wantFin {
				t.Fatalf("summary FinishedAt = %v, want %v", sum.FinishedAt, wantFin)
			}
		}
	})
}
