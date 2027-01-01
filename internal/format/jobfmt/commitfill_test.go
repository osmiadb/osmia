package jobfmt_test

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
)

func applyCommitTimeOffsets(t *testing.T, raw []byte, offsets []int, ct ids.EpochMicros) []byte {
	t.Helper()
	out := bytes.Clone(raw)
	prevEnd := 0
	for i, off := range offsets {
		if off < prevEnd || off+8 > len(out) {
			t.Fatalf("offset[%d]=%d out of range or unsorted (prevEnd=%d len=%d)", i, off, prevEnd, len(out))
		}
		if got := ids.EpochMicros(binary.LittleEndian.Uint64(out[off : off+8])); got != jobfmt.PlaceholderCommitTime {
			t.Fatalf("offset[%d]=%d holds %d, want PlaceholderCommitTime %d", i, off, got, jobfmt.PlaceholderCommitTime)
		}
		binary.LittleEndian.PutUint64(out[off:off+8], uint64(ct))
		prevEnd = off + 8
	}
	return out
}

func TestEncodeJobRecordWithCommitTimeOffsetsParity(t *testing.T) {
	commitTimes := []struct {
		name string
		val  ids.EpochMicros
	}{
		{name: "zero", val: 0},
		{name: "hundred", val: 100},
		{name: "pre1970", val: -1234567890},
		{name: "2026", val: ids.EpochMicrosOf(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))},
		{name: "max_timestamp", val: ids.EpochMicrosOf(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC))},
	}

	for _, shape := range allShapes {
		for _, state := range allStates {
			rec := makeMatrixRecord(t, shape, state, 3)
			fills := []jobfmt.CommitTimeFill{
				jobfmt.NoCommitTimeFill{},
				jobfmt.FillStartedAt{AlsoFrozenNow: false},
			}
			if shape != shapeDDL {
				fills = append(fills, jobfmt.FillStartedAt{AlsoFrozenNow: true})
			}
			if state == jobfmt.JobStateSucceeded || state == jobfmt.JobStateKilled || (shape == shapeDDL && state == jobfmt.JobStateFailed) {
				fills = append(fills, jobfmt.FillFinishedAt{})
			}
			for _, fill := range fills {
				raw, offsets, err := jobfmt.EncodeJobRecordWithCommitTimeOffsets(rec, fill)
				if err != nil {
					t.Fatalf("%s/%s/%T: EncodeJobRecordWithCommitTimeOffsets failed: %v", shape, state, fill, err)
				}
				switch f := fill.(type) {
				case jobfmt.NoCommitTimeFill:
					if len(offsets) != 0 {
						t.Fatalf("%s/%s/NoCommitTimeFill offsets = %v, want empty", shape, state, offsets)
					}
					wantRaw, err := jobfmt.EncodeJobRecord(rec)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(raw, wantRaw) {
						t.Fatalf("%s/%s/NoCommitTimeFill bytes differ from EncodeJobRecord", shape, state)
					}
				case jobfmt.FillStartedAt:
					wantLen := 1
					if f.AlsoFrozenNow {
						wantLen = 2
					}
					if len(offsets) != wantLen {
						t.Fatalf("%s/%s/%+v offsets = %v, want len %d", shape, state, f, offsets, wantLen)
					}
				case jobfmt.FillFinishedAt:
					if len(offsets) != 1 {
						t.Fatalf("%s/%s/FillFinishedAt offsets = %v, want len 1", shape, state, offsets)
					}
				}
				for _, ct := range commitTimes {
					wantRec, err := fillCommitTime(rec, fill, ct.val)
					if err != nil {
						t.Fatalf("%s/%s/%T/%s: fillCommitTime failed: %v", shape, state, fill, ct.name, err)
					}
					materialized := applyCommitTimeOffsets(t, raw, offsets, ct.val)
					gotRec, err := jobfmt.DecodeJobRecord(materialized)
					if err != nil {
						t.Fatalf("%s/%s/%T/%s: DecodeJobRecord failed: %v", shape, state, fill, ct.name, err)
					}
					if !reflect.DeepEqual(gotRec, wantRec) {
						t.Fatalf("%s/%s/%T/%s: decoded record mismatch:\ngot:  %#v\nwant: %#v", shape, state, fill, ct.name, gotRec, wantRec)
					}
					sum, err := jobfmt.DecodeJobRecordSummary(materialized)
					if err != nil {
						t.Fatalf("%s/%s/%T/%s: DecodeJobRecordSummary failed: %v", shape, state, fill, ct.name, err)
					}
					wantSum, err := jobfmt.DecodeJobRecordSummary(mustEncodeJobRecord(t, wantRec))
					if err != nil {
						t.Fatal(err)
					}
					if sum != wantSum {
						t.Fatalf("%s/%s/%T/%s: summary = %+v, want %+v", shape, state, fill, ct.name, sum, wantSum)
					}
					if ct.val != 0 {
						wantRaw := mustEncodeJobRecord(t, wantRec)
						if !bytes.Equal(materialized, wantRaw) {
							t.Fatalf("%s/%s/%T/%s: materialized bytes differ from EncodeJobRecord", shape, state, fill, ct.name)
						}
					}
				}
			}
		}
	}
}

func TestEncodeJobRecordWithCommitTimeOffsetsRejections(t *testing.T) {
	ddl := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateRunning, 0)
	ddlFailedNoFin := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateFailed, 1)
	ddlFailedNoFin.Status = jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.CheckViolation, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}
	dmlPaused := makeMatrixRecord(t, shapeGlobal, jobfmt.JobStatePaused, 1)
	dmlFailed := makeMatrixRecord(t, shapeGlobal, jobfmt.JobStateFailed, 1)
	var zeroRec jobfmt.JobRecord
	nilSpec := ddl
	nilSpec.Spec = nil
	nilStatus := ddl
	nilStatus.Status = nil

	for _, tc := range []struct {
		name string
		rec  jobfmt.JobRecord
		fill jobfmt.CommitTimeFill
	}{
		{name: "nil fill", rec: ddl, fill: nil},
		{name: "zero record with NoCommitTimeFill", rec: zeroRec, fill: jobfmt.NoCommitTimeFill{}},
		{name: "zero record with FillStartedAt", rec: zeroRec, fill: jobfmt.FillStartedAt{AlsoFrozenNow: false}},
		{name: "nil spec with FillFinishedAt", rec: nilSpec, fill: jobfmt.FillFinishedAt{}},
		{name: "nil status with FillFinishedAt", rec: nilStatus, fill: jobfmt.FillFinishedAt{}},
		{name: "AlsoFrozenNow on DDL", rec: ddl, fill: jobfmt.FillStartedAt{AlsoFrozenNow: true}},
		{name: "AlsoFrozenNow on nil spec", rec: nilSpec, fill: jobfmt.FillStartedAt{AlsoFrozenNow: true}},
		{name: "FillFinishedAt on RUNNING", rec: ddl, fill: jobfmt.FillFinishedAt{}},
		{name: "FillFinishedAt on PAUSED", rec: dmlPaused, fill: jobfmt.FillFinishedAt{}},
		{name: "FillFinishedAt on DML FAILED", rec: dmlFailed, fill: jobfmt.FillFinishedAt{}},
		{name: "FillFinishedAt on DDL FAILED missing finished_at", rec: ddlFailedNoFin, fill: jobfmt.FillFinishedAt{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, offsets, err := jobfmt.EncodeJobRecordWithCommitTimeOffsets(tc.rec, tc.fill)
			if err == nil {
				t.Fatalf("%s: expected error, got raw=%d offsets=%v", tc.name, len(raw), offsets)
			}
			if raw != nil || offsets != nil {
				t.Fatalf("%s: expected nil raw and offsets on error, got raw=%d offsets=%v", tc.name, len(raw), offsets)
			}
		})
	}
}

func TestEncodeJobRecordWithCommitTimeOffsetsIgnoresDecoyPayloadBytes(t *testing.T) {
	// PlaceholderCommitTime (math.MaxInt64) encodes in little-endian as
	// [ff ff ff ff ff ff ff 7f], which is invalid UTF-8 and invalid in tenant
	// IDs, so Embed it directly in the 32-byte fence token digest alongside
	// wire tags for fields 5, 6, 12, and 14, and fill statement, tenant ID,
	// JWT subject, and failure message with maximal/tagged ASCII decoys.
	var digest [32]byte
	var pos int
	for _, fieldNum := range []protowire.Number{5, 6, 14} {
		tmp := protowire.AppendTag(nil, fieldNum, protowire.Fixed64Type)
		tmp = protowire.AppendFixed64(tmp, uint64(jobfmt.PlaceholderCommitTime))
		pos += copy(digest[pos:], tmp)
	}
	jwtOwner := jobfmt.JobOwner{
		Origin: jobfmt.OriginUser{},
		Roles:  []jobfmt.JobRole{{ID: opt.Some(ids.ObjectID(1)), Name: "role_name"}},
		Credential: jobfmt.JWTCredential{
			IssuerName: "issuer",
			Subject:    strings.Repeat(")subject_decoy", 10),
		},
	}
	dmlRec := baseDMLRecord(t, jobfmt.DMLJobSpec{
		Scope: jobfmt.DMLSingleTenant{
			Tenant: jobfmt.JobTenantRef{
				TypeID:   1,
				ID:       "tenant-decoy-5-6-12-14",
				TypeName: opt.Some("public.tenant_type"),
			},
			Registration:          jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: digest},
			LeaseEpoch:            ids.LeaseEpoch(7),
			CredentialTenantBound: true,
		},
		Statement:         jobfmt.DMLUpdate{},
		TargetNamespaceID: opt.Some(ids.ObjectID(2)),
		TargetTableID:     ids.ObjectID(10),
		FrozenNow:         jobfmt.PlaceholderCommitTime,
	})
	dmlRec.Owner = jwtOwner

	ddlFailed := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateFailed, 4)
	ddlFailed.Statement = strings.Repeat("SELECT 1 /* )1q */; ", 1000)
	ddlFailed.Owner = jwtOwner
	ddlFailed.Status = jobfmt.StatusFailed{
		FinishedAt: opt.Some(jobfmt.PlaceholderCommitTime),
		Failure: jobfmt.JobFailure{
			Reason:  reasons.CheckViolation,
			Message: strings.Repeat("failure decoy ", 100),
		},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}

	commitAt := ids.EpochMicros(1700000000123456)
	for _, tc := range []struct {
		name string
		rec  jobfmt.JobRecord
		fill jobfmt.CommitTimeFill
		want int
	}{
		{name: "dml_started_and_frozen_with_raw_digest_decoys", rec: dmlRec, fill: jobfmt.FillStartedAt{AlsoFrozenNow: true}, want: 2},
		{name: "ddl_failed_finished_with_long_statement_and_failure", rec: ddlFailed, fill: jobfmt.FillFinishedAt{}, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, offsets, err := jobfmt.EncodeJobRecordWithCommitTimeOffsets(tc.rec, tc.fill)
			if err != nil {
				t.Fatalf("EncodeJobRecordWithCommitTimeOffsets: %v", err)
			}
			if len(offsets) != tc.want {
				t.Fatalf("len(offsets) = %d, want %d (%v)", len(offsets), tc.want, offsets)
			}
			materialized := applyCommitTimeOffsets(t, raw, offsets, commitAt)
			wantRec, err := fillCommitTime(tc.rec, tc.fill, commitAt)
			if err != nil {
				t.Fatal(err)
			}
			wantRaw := mustEncodeJobRecord(t, wantRec)
			if !bytes.Equal(materialized, wantRaw) {
				t.Fatalf("materialized bytes differ from EncodeJobRecord")
			}
			gotRec, err := jobfmt.DecodeJobRecord(materialized)
			if err != nil {
				t.Fatalf("DecodeJobRecord: %v", err)
			}
			if !reflect.DeepEqual(gotRec, wantRec) {
				t.Fatalf("decoded mismatch:\ngot:  %#v\nwant: %#v", gotRec, wantRec)
			}
		})
	}
}

func mustEncodeJobRecord(t *testing.T, rec jobfmt.JobRecord) []byte {
	t.Helper()
	b, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatalf("EncodeJobRecord: %v", err)
	}
	return b
}
