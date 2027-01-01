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
