package jobfmt_test

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"google.golang.org/protobuf/encoding/protowire"
)

func FuzzDecodeJobRecord(f *testing.F) {
	rec := jobfmt.JobRecord{
		ID:        mustJobID(f, "019512ef-0000-7000-8000-000000000044"),
		Statement: "START JOB ALTER TABLE public.t ADD INDEX (c)",
		Status: jobfmt.StatusFailed{
			FinishedAt:   opt.Some(ids.EpochMicros(200)),
			Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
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
	dmlRec := jobfmt.JobRecord{
		ID:        mustJobID(f, "019512ef-0000-7000-8000-000000000045"),
		Statement: "",
		Status: jobfmt.StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
			FailedTenant: opt.Some(jobfmt.JobTenantRef{TypeID: 1, ID: "tenant-a"}),
		},
		ProcessedRows: 5,
		StartedAt:     ids.EpochMicros(100),
		StopSeq:       2,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(1)), Name: "admin"}},
			Credential: jobfmt.NoCredential{},
		},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLScopeCrossTenant,
			RegistrationScope: jobfmt.DMLRegistrationUnbound{},
			StatementKind:     jobfmt.DMLStmtDelete,
			TargetTableID:     10,
			SourceTableID:     opt.None[ids.ObjectID](),
			Tenant:            opt.None[jobfmt.JobTenantRef](),
			FrozenNow:         ids.EpochMicros(100),
			LeaseEpoch:        0,
		},
	}
	dmlSeed, err := jobfmt.EncodeJobRecord(dmlRec)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(dmlSeed)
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
			FinishedAt:   opt.Some(ids.EpochMicros(200)),
			Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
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
	for _, tc := range wireCases(seed) {
		f.Add(tc.data)
	}
	dmlRec := jobfmt.JobRecord{
		ID:        mustJobID(f, "019512ef-0000-7000-8000-000000000045"),
		Statement: "",
		Status: jobfmt.StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "check failed"},
			FailedTenant: opt.Some(jobfmt.JobTenantRef{TypeID: 1, ID: "tenant-a"}),
		},
		ProcessedRows: 5,
		StartedAt:     ids.EpochMicros(100),
		StopSeq:       2,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(1)), Name: "admin"}},
			Credential: jobfmt.NoCredential{},
		},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLScopeCrossTenant,
			RegistrationScope: jobfmt.DMLRegistrationUnbound{},
			StatementKind:     jobfmt.DMLStmtDelete,
			TargetTableID:     10,
			SourceTableID:     opt.None[ids.ObjectID](),
			Tenant:            opt.None[jobfmt.JobTenantRef](),
			FrozenNow:         ids.EpochMicros(100),
			LeaseEpoch:        0,
		},
	}
	dmlSeed, err := jobfmt.EncodeJobRecord(dmlRec)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(dmlSeed)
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

type wireCase struct {
	name string
	data []byte
	ok   bool
}

// wireCases appends wire-format corner cases to the valid record seed.
func wireCases(seed []byte) []wireCase {
	with := func(suffix ...[]byte) []byte { return slices.Concat(append([][]byte{seed}, suffix...)...) }
	varint := func(num protowire.Number, v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, num, protowire.VarintType), v)
	}
	fixed32 := func(num protowire.Number) []byte {
		return protowire.AppendFixed32(protowire.AppendTag(nil, num, protowire.Fixed32Type), 0)
	}
	bytesField := func(num protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), v)
	}
	ddl := func(v []byte) []byte { return bytesField(10, v) }
	// A tag above the largest valid field number.
	tooLarge := protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 0)

	var cases []wireCase
	for num := protowire.Number(1); num <= 13; num++ {
		cases = append(cases, wireCase{fmt.Sprintf("field %d with fixed32 type", num), with(fixed32(num)), true})
	}
	for num := protowire.Number(1); num <= 3; num++ {
		cases = append(cases, wireCase{fmt.Sprintf("DDL field %d with fixed32 type", num), with(ddl(fixed32(num))), true})
	}
	return append(cases,
		wireCase{"repeated DDL overwrites namespace with zero", with(ddl(varint(1, 0))), false},
		wireCase{"repeated DDL overwrites table with zero", with(ddl(varint(2, 0))), false},
		wireCase{"repeated DDL keeps absent IDs", with(ddl(nil)), true},
		wireCase{"field number out of range", with(tooLarge), false},
		wireCase{"DDL field number out of range", with(ddl(tooLarge)), false},
		wireCase{"invalid UTF-8 in an overwritten statement", slices.Concat(bytesField(2, []byte{0xff}), seed), false},
		wireCase{"state overwritten with unspecified", with(varint(3, 0)), false},
		wireCase{"end group tag", with(protowire.AppendTag(nil, 1, protowire.EndGroupType)), false},
	)
}

func TestDecodeJobRecordSummaryAgreesOnWireCases(t *testing.T) {
	seed, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            mustJobID(t, "019512ef-0000-7000-8000-000000000044"),
		Statement:     "START JOB ALTER TABLE public.t ADD INDEX (c)",
		Status:        jobfmt.StatusRunning{},
		StartedAt:     ids.EpochMicros(100),
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 2, CatalogVersion: 3},
		ProcessedRows: 0,
		StopSeq:       0,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range wireCases(seed) {
		t.Run(tc.name, func(t *testing.T) {
			_, fullErr := jobfmt.DecodeJobRecord(tc.data)
			_, sumErr := jobfmt.DecodeJobRecordSummary(tc.data)
			if (fullErr == nil) != tc.ok || (sumErr == nil) != tc.ok {
				t.Fatalf("full error = %v, summary error = %v, want success %t", fullErr, sumErr, tc.ok)
			}
		})
	}
}

func FuzzDecodeDMLExecPayload(f *testing.F) {
	seed, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL: "START JOB UPDATE public.t SET a = $a WHERE id = $b",
		Params: []jobfmt.NamedParamValue{
			{Name: "a", ValueBytes: []byte{0x08, 0x00}},
			{Name: "b", ValueBytes: []byte{0x18, 0x2a}},
		},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Add([]byte{0x0a, 0x01, 'x'})
	f.Fuzz(func(t *testing.T, data []byte) {
		var got jobfmt.DMLExecPayload
		var decErr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			got, decErr = jobfmt.DecodeDMLExecPayload(data)
		})
		if decErr != nil {
			return
		}
		again, err := jobfmt.EncodeDMLExecPayload(got)
		if err != nil {
			t.Fatalf("EncodeDMLExecPayload of decoded value failed: %v", err)
		}
		rt, err := jobfmt.DecodeDMLExecPayload(again)
		if err != nil {
			t.Fatalf("re-DecodeDMLExecPayload failed: %v", err)
		}
		again2, err := jobfmt.EncodeDMLExecPayload(rt)
		if err != nil || !bytes.Equal(again, again2) {
			t.Fatalf("re-encode not deterministic: err=%v len=%d vs %d", err, len(again), len(again2))
		}
	})
}

func FuzzDecodeJobRowCursor(f *testing.F) {
	for _, c := range []jobfmt.JobRowCursor{
		{StopSeq: 0, ProcessedRows: 0, PrimaryKey: nil},
		{StopSeq: 3, ProcessedRows: 100, PrimaryKey: []byte{1, 2, 3}},
	} {
		b, err := jobfmt.EncodeJobRowCursor(c)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var got jobfmt.JobRowCursor
		var decErr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			got, decErr = jobfmt.DecodeJobRowCursor(data)
		})
		if decErr != nil {
			return
		}
		again, err := jobfmt.EncodeJobRowCursor(got)
		if err != nil {
			t.Fatalf("EncodeJobRowCursor of decoded value failed: %v", err)
		}
		again2, err := jobfmt.EncodeJobRowCursor(got)
		if err != nil || !bytes.Equal(again, again2) {
			t.Fatalf("re-encode not deterministic: err=%v len=%d vs %d", err, len(again), len(again2))
		}
	})
}

func FuzzDecodeJobStatement(f *testing.F) {
	seed, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{
		Statement: "START JOB DELETE FROM public.t WHERE id = ?",
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var got jobfmt.JobStatement
		var decErr error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			got, decErr = jobfmt.DecodeJobStatement(data)
		})
		if decErr != nil {
			return
		}
		again, err := jobfmt.EncodeJobStatement(got)
		if err != nil {
			t.Fatalf("EncodeJobStatement of decoded value failed: %v", err)
		}
		again2, err := jobfmt.EncodeJobStatement(got)
		if err != nil || !bytes.Equal(again, again2) {
			t.Fatalf("re-encode not deterministic: err=%v len=%d vs %d", err, len(again), len(again2))
		}
	})
}
