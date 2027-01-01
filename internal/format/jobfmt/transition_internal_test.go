package jobfmt

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestNilDMLScopeAndSpecRejected(t *testing.T) {
	t.Run("dmlReservationEffect", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			scope  DMLScope
			paused bool
		}{
			{name: "nil start", scope: nil, paused: false},
			{name: "nil pause", scope: nil, paused: true},
		} {
			if _, err := dmlReservationEffect(tc.scope, tc.paused, 7); err == nil {
				t.Fatalf("dmlReservationEffect(%s) succeeded, want structural error", tc.name)
			}
		}
	})

	t.Run("terminalDMLEffects", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			spec JobSpec
		}{
			{
				name: "nil DML scope",
				spec: DMLJobSpec{
					Scope:             nil,
					Statement:         DMLUpdate{},
					TargetNamespaceID: opt.None[ids.ObjectID](),
					TargetTableID:     ids.ObjectID(1),
					FrozenNow:         0,
				},
			},
			{name: "nil job spec", spec: nil},
		} {
			if _, _, err := terminalDMLEffects(tc.spec); err == nil {
				t.Fatalf("terminalDMLEffects(%s) succeeded, want structural error", tc.name)
			}
		}
	})

	t.Run("applyFailDML", func(t *testing.T) {
		var sc DMLScope
		rec := JobRecord{
			ID:            ids.JobID{},
			Statement:     "",
			Status:        StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     0,
			StopSeq:       0,
			Owner:         JobOwner{Origin: OriginUser{}, Roles: nil, Credential: NoCredential{}},
			Spec: DMLJobSpec{
				Scope:             sc,
				Statement:         DMLUpdate{},
				TargetNamespaceID: opt.None[ids.ObjectID](),
				TargetTableID:     ids.ObjectID(1),
				FrozenNow:         0,
			},
		}
		cmd := FailDML{
			Reason:        reasons.Error{},
			Message:       "boom",
			ProcessedRows: opt.None[uint64](),
		}
		if _, _, err := applyFailDML(rec, cmd); err == nil {
			t.Fatalf("applyFailDML(%T) succeeded, want structural error", sc)
		} else if !strings.Contains(err.Error(), "unsupported DML job scope") {
			t.Fatalf("applyFailDML(%T) err = %q, want unsupported DML job scope", sc, err.Error())
		}
	})

	t.Run("applyRestorePause", func(t *testing.T) {
		var sp JobSpec
		rec := JobRecord{
			ID:            ids.JobID{},
			Statement:     "",
			Status:        StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     0,
			StopSeq:       0,
			Owner:         JobOwner{Origin: OriginUser{}, Roles: nil, Credential: NoCredential{}},
			Spec:          sp,
		}
		if _, _, err := applyRestorePause(rec); err == nil {
			t.Fatalf("applyRestorePause(%T) succeeded, want structural error", sp)
		} else if !strings.Contains(err.Error(), "unsupported job spec") || strings.Contains(err.Error(), "encode job record") {
			t.Fatalf("applyRestorePause(%T) err = %q, want direct unsupported job spec error", sp, err.Error())
		}
	})
}

func TestPointerVariantsAndNilRejected(t *testing.T) {
	rawID := [16]byte{1, 2, 3, 4, 5, 6, 0x70, 8, 0x80, 1, 1, 1, 1, 1, 1, 1}
	jobID, err := ids.JobIDFromBytes(rawID[:])
	if err != nil {
		t.Fatalf("JobIDFromBytes: %v", err)
	}
	validSingle := DMLSingleTenant{
		Tenant: JobTenantRef{
			TypeID:   ids.TenantTypeID(1),
			ID:       "t1",
			TypeName: opt.None[string](),
		},
		Registration:          DMLRegistrationUnbound{},
		LeaseEpoch:            ids.LeaseEpoch(1),
		CredentialTenantBound: false,
	}
	validGlobal := DMLGlobal{LeaseEpoch: ids.LeaseEpoch(1)}
	validCross := DMLCrossTenant{}
	validDDL := DDLJobSpec{
		NamespaceID:    ids.ObjectID(1),
		TableID:        ids.ObjectID(1),
		CatalogVersion: ids.CatalogVersion(1),
	}
	validDML := DMLJobSpec{
		Scope:             validGlobal,
		Statement:         DMLUpdate{},
		TargetNamespaceID: opt.None[ids.ObjectID](),
		TargetTableID:     ids.ObjectID(1),
		FrozenNow:         ids.EpochMicros(1),
	}
	makeRec := func(sp JobSpec, stmt string) JobRecord {
		return JobRecord{
			ID:            jobID,
			Statement:     stmt,
			Status:        StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     ids.EpochMicros(1),
			StopSeq:       1,
			Owner:         JobOwner{Origin: OriginUser{}, Roles: nil, Credential: NoCredential{}},
			Spec:          sp,
		}
	}
	dmlWithScope := func(sc DMLScope) DMLJobSpec {
		sp := validDML
		sp.Scope = sc
		return sp
	}

	t.Run("EncodeJobRecord", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			rec     JobRecord
			wantErr string
		}{
			{name: "nil spec", rec: makeRec(nil, ""), wantErr: "spec is nil"},
			{name: "ptr DDLJobSpec", rec: makeRec(&validDDL, "ALTER TABLE t ADD INDEX i (a)"), wantErr: "unsupported spec *jobfmt.DDLJobSpec"},
			{name: "ptr DMLJobSpec", rec: makeRec(&validDML, ""), wantErr: "unsupported spec *jobfmt.DMLJobSpec"},
			{name: "nil DML scope", rec: makeRec(dmlWithScope(nil), ""), wantErr: "DML job scope is nil"},
			{name: "ptr DMLGlobal scope", rec: makeRec(dmlWithScope(&validGlobal), ""), wantErr: "unsupported DML job scope *jobfmt.DMLGlobal"},
			{name: "ptr DMLSingleTenant scope", rec: makeRec(dmlWithScope(&validSingle), ""), wantErr: "unsupported DML job scope *jobfmt.DMLSingleTenant"},
			{name: "ptr DMLCrossTenant scope", rec: makeRec(dmlWithScope(&validCross), ""), wantErr: "unsupported DML job scope *jobfmt.DMLCrossTenant"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := EncodeJobRecord(tc.rec); err == nil {
					t.Fatalf("EncodeJobRecord(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("EncodeJobRecord(%s) err = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("dmlSpecToProto", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			scope   DMLScope
			wantErr string
		}{
			{name: "nil scope", scope: nil, wantErr: "DML job scope is nil"},
			{name: "ptr DMLGlobal", scope: &validGlobal, wantErr: "unsupported DML job scope *jobfmt.DMLGlobal"},
			{name: "ptr DMLSingleTenant", scope: &validSingle, wantErr: "unsupported DML job scope *jobfmt.DMLSingleTenant"},
			{name: "ptr DMLCrossTenant", scope: &validCross, wantErr: "unsupported DML job scope *jobfmt.DMLCrossTenant"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := dmlSpecToProto(dmlWithScope(tc.scope)); err == nil {
					t.Fatalf("dmlSpecToProto(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("dmlSpecToProto(%s) err = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("applyFailDML", func(t *testing.T) {
		cmd := FailDML{
			Reason:        reasons.Error{},
			Message:       "boom",
			ProcessedRows: opt.None[uint64](),
		}
		for _, tc := range []struct {
			name    string
			scope   DMLScope
			wantErr string
		}{
			{name: "nil scope", scope: nil, wantErr: "unsupported DML job scope <nil>"},
			{name: "ptr DMLGlobal", scope: &validGlobal, wantErr: "unsupported DML job scope *jobfmt.DMLGlobal"},
			{name: "ptr DMLSingleTenant", scope: &validSingle, wantErr: "unsupported DML job scope *jobfmt.DMLSingleTenant"},
			{name: "ptr DMLCrossTenant", scope: &validCross, wantErr: "unsupported DML job scope *jobfmt.DMLCrossTenant"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, err := applyFailDML(makeRec(dmlWithScope(tc.scope), ""), cmd); err == nil {
					t.Fatalf("applyFailDML(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) || strings.Contains(err.Error(), "encode job record") {
					t.Fatalf("applyFailDML(%s) err = %q, want direct %q", tc.name, err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("applyRestorePause", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			rec     JobRecord
			wantErr string
		}{
			{name: "nil spec", rec: makeRec(nil, ""), wantErr: "unsupported job spec <nil>"},
			{name: "ptr DDLJobSpec", rec: makeRec(&validDDL, "ALTER TABLE t ADD INDEX i (a)"), wantErr: "unsupported job spec *jobfmt.DDLJobSpec"},
			{name: "ptr DMLJobSpec", rec: makeRec(&validDML, ""), wantErr: "unsupported job spec *jobfmt.DMLJobSpec"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, err := applyRestorePause(tc.rec); err == nil {
					t.Fatalf("applyRestorePause(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) || strings.Contains(err.Error(), "encode job record") {
					t.Fatalf("applyRestorePause(%s) err = %q, want direct %q", tc.name, err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("dmlReservationEffect", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			scope   DMLScope
			wantErr string
		}{
			{name: "nil scope", scope: nil, wantErr: "unsupported DML job scope <nil>"},
			{name: "ptr DMLGlobal", scope: &validGlobal, wantErr: "unsupported DML job scope *jobfmt.DMLGlobal"},
			{name: "ptr DMLSingleTenant", scope: &validSingle, wantErr: "unsupported DML job scope *jobfmt.DMLSingleTenant"},
			{name: "ptr DMLCrossTenant", scope: &validCross, wantErr: "unsupported DML job scope *jobfmt.DMLCrossTenant"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := dmlReservationEffect(tc.scope, true, 7); err == nil {
					t.Fatalf("dmlReservationEffect(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("dmlReservationEffect(%s) err = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
				}
			})
		}
	})

	t.Run("terminalDMLEffects", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			spec    JobSpec
			wantErr string
		}{
			{name: "nil spec", spec: nil, wantErr: "unsupported job spec <nil>"},
			{name: "ptr DDLJobSpec", spec: &validDDL, wantErr: "unsupported job spec *jobfmt.DDLJobSpec"},
			{name: "ptr DMLJobSpec", spec: &validDML, wantErr: "unsupported job spec *jobfmt.DMLJobSpec"},
			{name: "nil DML scope", spec: dmlWithScope(nil), wantErr: "unsupported DML job scope <nil>"},
			{name: "ptr DMLGlobal scope", spec: dmlWithScope(&validGlobal), wantErr: "unsupported DML job scope *jobfmt.DMLGlobal"},
			{name: "ptr DMLSingleTenant scope", spec: dmlWithScope(&validSingle), wantErr: "unsupported DML job scope *jobfmt.DMLSingleTenant"},
			{name: "ptr DMLCrossTenant scope", spec: dmlWithScope(&validCross), wantErr: "unsupported DML job scope *jobfmt.DMLCrossTenant"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, _, err := terminalDMLEffects(tc.spec); err == nil {
					t.Fatalf("terminalDMLEffects(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
				} else if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("terminalDMLEffects(%s) err = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
				}
			})
		}
	})
}
