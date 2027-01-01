package jobfmt_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

type recordShape uint8

const (
	shapeDDL recordShape = iota
	shapeSingleUnbound
	shapeSingleBound
	shapeGlobal
	shapeCrossTenant
)

var allShapes = []recordShape{
	shapeDDL,
	shapeSingleUnbound,
	shapeSingleBound,
	shapeGlobal,
	shapeCrossTenant,
}

func (s recordShape) String() string {
	switch s {
	case shapeDDL:
		return "DDL"
	case shapeSingleUnbound:
		return "SingleUnbound"
	case shapeSingleBound:
		return "SingleBound"
	case shapeGlobal:
		return "Global"
	case shapeCrossTenant:
		return "CrossTenant"
	default:
		return "unknown"
	}
}

func (s recordShape) kind() jobfmt.JobKind {
	if s == shapeDDL {
		return jobfmt.JobKindDDL
	}
	return jobfmt.JobKindDML
}

func (s recordShape) isSingle() bool {
	return s == shapeSingleUnbound || s == shapeSingleBound
}

var allStates = []jobfmt.JobState{
	jobfmt.JobStateRunning,
	jobfmt.JobStatePaused,
	jobfmt.JobStateSucceeded,
	jobfmt.JobStateFailed,
	jobfmt.JobStateKilled,
}

var stopSeqBoundaries = []uint64{
	0,
	1,
	math.MaxUint64 - 1,
	math.MaxUint64,
}

const (
	testFinishedAt    = ids.EpochMicros(1700000500_000000)
	testCommitTime    = ids.EpochMicros(1700000900_000000)
	testProcessedRows = uint64(77)
	testInitialRows   = uint64(19)
)

var (
	testFenceDigest = sha256.Sum256([]byte("test-fence-token"))
	testAltDigest   = sha256.Sum256([]byte("alt-fence-token"))
	testTenantRef   = jobfmt.JobTenantRef{
		TypeID:   ids.TenantTypeID(2),
		ID:       "tenant-alpha",
		TypeName: opt.Some("public.workspace"),
	}
	testFailedTenant = jobfmt.JobTenantRef{
		TypeID:   ids.TenantTypeID(2),
		ID:       "tenant-beta",
		TypeName: opt.Some("public.workspace"),
	}
	testOwner = jobfmt.JobOwner{
		Origin: jobfmt.OriginUser{},
		Roles: []jobfmt.JobRole{
			{ID: opt.Some(ids.ObjectID(9)), Name: "operator"},
		},
		Credential: jobfmt.JWTCredential{IssuerName: "idp", Subject: "secret-jwt-subject"},
	}
)

func makeMatrixRecord(tb testing.TB, shape recordShape, state jobfmt.JobState, stopSeq uint64) jobfmt.JobRecord {
	tb.Helper()
	var status jobfmt.JobStatus
	switch state {
	case jobfmt.JobStateRunning:
		status = jobfmt.StatusRunning{}
	case jobfmt.JobStatePaused:
		status = jobfmt.StatusPaused{}
	case jobfmt.JobStateSucceeded:
		status = jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(1700000200_000000)}
	case jobfmt.JobStateFailed:
		if shape == shapeDDL {
			status = jobfmt.StatusFailed{
				FinishedAt:   opt.Some(ids.EpochMicros(1700000300_000000)),
				Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "old-secret-failure"},
				FailedTenant: opt.None[jobfmt.JobTenantRef](),
			}
		} else {
			ft := opt.None[jobfmt.JobTenantRef]()
			if shape == shapeCrossTenant {
				ft = opt.Some(testFailedTenant)
			}
			status = jobfmt.StatusFailed{
				FinishedAt:   opt.None[ids.EpochMicros](),
				Failure:      jobfmt.JobFailure{Reason: reasons.UniqueViolation, Message: "old-secret-failure"},
				FailedTenant: ft,
			}
		}
	case jobfmt.JobStateKilled:
		status = jobfmt.StatusKilled{FinishedAt: ids.EpochMicros(1700000400_000000)}
	default:
		tb.Fatalf("unexpected state %v", state)
	}

	var stmt string
	var spec jobfmt.JobSpec
	switch shape {
	case shapeDDL:
		stmt = "START JOB ALTER TABLE public.users ADD INDEX (email)"
		spec = jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 7, CatalogVersion: 15}
	case shapeSingleUnbound:
		spec = jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                testTenantRef,
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            ids.LeaseEpoch(3),
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     ids.ObjectID(7),
			FrozenNow:         ids.EpochMicros(1700000100_000000),
		}
	case shapeSingleBound:
		spec = jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                testTenantRef,
				Registration:          jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: testFenceDigest},
				LeaseEpoch:            ids.LeaseEpoch(3),
				CredentialTenantBound: true,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     ids.ObjectID(7),
			FrozenNow:         ids.EpochMicros(1700000100_000000),
		}
	case shapeGlobal:
		spec = jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLGlobal{LeaseEpoch: ids.LeaseEpoch(5)},
			Statement:         jobfmt.DMLInsertSelect{Source: ids.ObjectID(8), SourceNamespaceID: opt.Some(ids.ObjectID(1)), HasConflictUpdate: true},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     ids.ObjectID(7),
			FrozenNow:         ids.EpochMicros(1700000100_000000),
		}
	case shapeCrossTenant:
		spec = jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     ids.ObjectID(7),
			FrozenNow:         ids.EpochMicros(1700000100_000000),
		}
	default:
		tb.Fatalf("unexpected shape %v", shape)
	}

	return jobfmt.JobRecord{
		ID:            mustJobID(tb, "019512ef-0000-7000-8000-000000000099"),
		Statement:     stmt,
		Status:        status,
		ProcessedRows: testInitialRows,
		StartedAt:     ids.EpochMicros(1700000000_000000),
		StopSeq:       stopSeq,
		Owner:         testOwner,
		Spec:          spec,
	}
}

func assertRecordRoundTrips(t *testing.T, rec jobfmt.JobRecord) {
	t.Helper()
	raw, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatalf("EncodeJobRecord failed: %v", err)
	}
	decoded, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		t.Fatalf("DecodeJobRecord failed: %v", err)
	}
	if !reflect.DeepEqual(decoded, rec) {
		t.Fatalf("DecodeJobRecord mismatch:\ngot:  %#v\nwant: %#v", decoded, rec)
	}
	summary, err := jobfmt.DecodeJobRecordSummary(raw)
	if err != nil {
		t.Fatalf("DecodeJobRecordSummary failed: %v", err)
	}
	var wantFin opt.Val[ids.EpochMicros]
	switch st := rec.Status.(type) {
	case jobfmt.StatusSucceeded:
		wantFin = opt.Some(st.FinishedAt)
	case jobfmt.StatusFailed:
		wantFin = st.FinishedAt
	case jobfmt.StatusKilled:
		wantFin = opt.Some(st.FinishedAt)
	case jobfmt.StatusRunning, jobfmt.StatusPaused:
	}
	wantSummary := jobfmt.JobRecordSummary{
		ID:         rec.ID,
		State:      rec.State(),
		Kind:       rec.Spec.Kind(),
		FinishedAt: wantFin,
	}
	if summary != wantSummary {
		t.Fatalf("DecodeJobRecordSummary = %#v, want %#v", summary, wantSummary)
	}
}

type outcomeKind uint8

const (
	outcomeStructuralErr outcomeKind = iota
	outcomeExhaustedErr
	outcomeInvalid
	outcomeNoWrite
	outcomeWrite
)

type expectedCell struct {
	outcome outcomeKind
	rec     jobfmt.JobRecord
	effects jobfmt.Effects
}

func oracleNoEffects() jobfmt.Effects {
	return jobfmt.Effects{
		WriteRecord:       false,
		StateChanged:      false,
		Event:             jobfmt.NoJobEvent{},
		Reservation:       jobfmt.NoReservationEffect{},
		CommitTimeFill:    jobfmt.NoCommitTimeFill{},
		ReleaseShardLease: false,
	}
}

func satNext(seq uint64) uint64 {
	if seq == math.MaxUint64 {
		return math.MaxUint64
	}
	return seq + 1
}

func withRegistration(spec jobfmt.JobSpec, reg jobfmt.DMLRegistrationScope) jobfmt.JobSpec {
	dml := spec.(jobfmt.DMLJobSpec)
	sc := dml.Scope.(jobfmt.DMLSingleTenant)
	sc.Registration = reg
	dml.Scope = sc
	return dml
}

func oracleTerminalDML(shape recordShape) (jobfmt.ReservationEffect, bool) {
	switch shape {
	case shapeDDL:
		return jobfmt.NoReservationEffect{}, false
	case shapeCrossTenant:
		return jobfmt.ClearReservation{}, false
	case shapeSingleUnbound, shapeSingleBound, shapeGlobal:
		return jobfmt.NoReservationEffect{}, true
	default:
		panic("unexpected shape")
	}
}

type matrixCmd struct {
	name string
	cmd  jobfmt.Command
}

func matrixCommands(headerStopSeq uint64) []matrixCmd {
	return []matrixCmd{
		{name: "PauseDDL", cmd: jobfmt.PauseDDL{HeaderStopSeq: headerStopSeq}},
		{name: "ResumeDDL", cmd: jobfmt.ResumeDDL{HeaderStopSeq: headerStopSeq}},
		{name: "PauseDML", cmd: jobfmt.PauseDML{}},
		{name: "StopCrossTenantDML", cmd: jobfmt.StopCrossTenantDML{}},
		{name: "ResumeSingleTenantDML", cmd: jobfmt.ResumeSingleTenantDML{Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: testAltDigest}}},
		{name: "ResumeGlobalDML", cmd: jobfmt.ResumeGlobalDML{}},
		{name: "ResumeCrossTenantDML", cmd: jobfmt.ResumeCrossTenantDML{}},
		{name: "UnbindFence", cmd: jobfmt.UnbindFence{}},
		{name: "Succeed", cmd: jobfmt.Succeed{FinishedAt: testFinishedAt, ProcessedRows: testProcessedRows}},
		{name: "FailDDL", cmd: jobfmt.FailDDL{FinishedAt: testFinishedAt, Reason: reasons.UniqueViolation, Message: "ddl boom"}},
		{name: "FailDML", cmd: jobfmt.FailDML{Reason: reasons.UniqueViolation, Message: "dml boom", ProcessedRows: opt.Some(testProcessedRows)}},
		{name: "FailCrossTenantDML", cmd: jobfmt.FailCrossTenantDML{Reason: reasons.UniqueViolation, Message: "cross boom", FailedTenant: opt.Some(testFailedTenant), ProcessedRows: opt.Some(testProcessedRows)}},
		{name: "Kill", cmd: jobfmt.Kill{FinishedAt: testFinishedAt, ProcessedRows: opt.Some(testProcessedRows)}},
		{name: "RestorePause", cmd: jobfmt.RestorePause{}},
		{name: "RestoreKill", cmd: jobfmt.RestoreKill{FinishedAt: testFinishedAt, ProcessedRows: opt.Some(testProcessedRows)}},
	}
}

func cellErr(outcome outcomeKind) expectedCell {
	var rec jobfmt.JobRecord
	var fx jobfmt.Effects
	return expectedCell{outcome: outcome, rec: rec, effects: fx}
}

func oracle(rec jobfmt.JobRecord, shape recordShape, state jobfmt.JobState, cmd jobfmt.Command) expectedCell {
	out := rec
	kind := shape.kind()
	switch c := cmd.(type) {
	case jobfmt.PauseDDL:
		if shape != shapeDDL {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStateRunning:
			out.StopSeq = c.HeaderStopSeq
			out.Status = jobfmt.StatusPaused{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStatePaused},
				Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStatePaused:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateSucceeded, jobfmt.JobStateFailed, jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.ResumeDDL:
		if shape != shapeDDL {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStatePaused:
			out.StopSeq = c.HeaderStopSeq
			out.Status = jobfmt.StatusRunning{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStateRunning},
				Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateRunning, jobfmt.JobStateSucceeded:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateFailed, jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.PauseDML:
		if shape == shapeDDL {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStateRunning:
			newSeq := satNext(rec.StopSeq)
			out.StopSeq = newSeq
			out.Status = jobfmt.StatusPaused{}
			var res jobfmt.ReservationEffect = jobfmt.NoReservationEffect{}
			if shape == shapeCrossTenant {
				res = jobfmt.SetReservation{Paused: true, StopSeq: newSeq}
			}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStatePaused},
				Reservation: res, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStatePaused:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateSucceeded, jobfmt.JobStateFailed, jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.StopCrossTenantDML:
		if shape != shapeCrossTenant {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStateRunning:
			newSeq := satNext(rec.StopSeq)
			out.StopSeq = newSeq
			out.Status = jobfmt.StatusPaused{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStatePaused},
				Reservation: jobfmt.SetReservation{Paused: true, StopSeq: newSeq}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStatePaused:
			newSeq := satNext(rec.StopSeq)
			out.StopSeq = newSeq
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: false, Event: jobfmt.NoJobEvent{},
				Reservation: jobfmt.SetReservation{Paused: true, StopSeq: newSeq}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateFailed:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: jobfmt.Effects{
				WriteRecord: false, StateChanged: false, Event: jobfmt.NoJobEvent{},
				Reservation: jobfmt.SetReservation{Paused: true, StopSeq: rec.StopSeq}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.ResumeSingleTenantDML:
		if !shape.isSingle() {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStatePaused, jobfmt.JobStateFailed:
			out.Spec = withRegistration(rec.Spec, c.Registration)
			out.Status = jobfmt.StatusRunning{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStateRunning},
				Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateRunning, jobfmt.JobStateSucceeded:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.ResumeGlobalDML:
		if shape != shapeGlobal {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStatePaused, jobfmt.JobStateFailed:
			out.Status = jobfmt.StatusRunning{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStateRunning},
				Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateRunning, jobfmt.JobStateSucceeded:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.ResumeCrossTenantDML:
		if shape != shapeCrossTenant {
			return cellErr(outcomeStructuralErr)
		}
		switch state {
		case jobfmt.JobStatePaused, jobfmt.JobStateFailed:
			newSeq := satNext(rec.StopSeq)
			out.StopSeq = newSeq
			out.Status = jobfmt.StatusRunning{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStateRunning},
				Reservation: jobfmt.SetReservation{Paused: false, StopSeq: newSeq}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateRunning, jobfmt.JobStateSucceeded:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.UnbindFence:
		if !shape.isSingle() {
			return cellErr(outcomeStructuralErr)
		}
		if shape == shapeSingleUnbound {
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		}
		switch state {
		case jobfmt.JobStateRunning:
			out.Spec = withRegistration(rec.Spec, jobfmt.DMLRegistrationUnbound{})
			out.StopSeq = satNext(rec.StopSeq)
			out.Status = jobfmt.StatusPaused{}
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStatePaused},
				Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStatePaused, jobfmt.JobStateFailed:
			out.Spec = withRegistration(rec.Spec, jobfmt.DMLRegistrationUnbound{})
			return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
				WriteRecord: true, StateChanged: false, Event: jobfmt.NoJobEvent{},
				Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
			}}
		case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
			return cellErr(outcomeInvalid)
		default:
			panic("unexpected state")
		}
	case jobfmt.Succeed:
		if state != jobfmt.JobStateRunning {
			return cellErr(outcomeInvalid)
		}
		out.ProcessedRows = c.ProcessedRows
		out.Status = jobfmt.StatusSucceeded{FinishedAt: c.FinishedAt}
		res, release := oracleTerminalDML(shape)
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStateSucceeded},
			Reservation: res, CommitTimeFill: jobfmt.FillFinishedAt{}, ReleaseShardLease: release,
		}}
	case jobfmt.FailDDL:
		if shape != shapeDDL {
			return cellErr(outcomeStructuralErr)
		}
		if state != jobfmt.JobStateRunning {
			return cellErr(outcomeInvalid)
		}
		out.Status = jobfmt.StatusFailed{
			FinishedAt:   opt.Some(c.FinishedAt),
			Failure:      jobfmt.JobFailure{Reason: c.Reason, Message: c.Message},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
		}
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.EventFailed{ID: rec.ID, Kind: kind},
			Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.FillFinishedAt{}, ReleaseShardLease: false,
		}}
	case jobfmt.FailDML:
		if !shape.isSingle() && shape != shapeGlobal {
			return cellErr(outcomeStructuralErr)
		}
		if state != jobfmt.JobStateRunning {
			return cellErr(outcomeInvalid)
		}
		out.StopSeq = satNext(rec.StopSeq)
		out.ProcessedRows = testProcessedRows
		out.Status = jobfmt.StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      jobfmt.JobFailure{Reason: c.Reason, Message: c.Message},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
		}
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.EventFailed{ID: rec.ID, Kind: kind},
			Reservation: jobfmt.NoReservationEffect{}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
		}}
	case jobfmt.FailCrossTenantDML:
		if shape != shapeCrossTenant {
			return cellErr(outcomeStructuralErr)
		}
		if state != jobfmt.JobStateRunning {
			return cellErr(outcomeInvalid)
		}
		newSeq := satNext(rec.StopSeq)
		out.StopSeq = newSeq
		out.ProcessedRows = testProcessedRows
		out.Status = jobfmt.StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      jobfmt.JobFailure{Reason: c.Reason, Message: c.Message},
			FailedTenant: c.FailedTenant,
		}
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.EventFailed{ID: rec.ID, Kind: kind},
			Reservation: jobfmt.SetReservation{Paused: true, StopSeq: newSeq}, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
		}}
	case jobfmt.Kill:
		switch state {
		case jobfmt.JobStateKilled:
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		case jobfmt.JobStateSucceeded:
			return cellErr(outcomeInvalid)
		case jobfmt.JobStateFailed:
			if shape == shapeDDL {
				return cellErr(outcomeInvalid)
			}
		case jobfmt.JobStateRunning, jobfmt.JobStatePaused:
		default:
			panic("unexpected state")
		}
		out.StopSeq = satNext(rec.StopSeq)
		out.ProcessedRows = testProcessedRows
		out.Status = jobfmt.StatusKilled{FinishedAt: c.FinishedAt}
		res, release := oracleTerminalDML(shape)
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.EventStateChanged{ID: rec.ID, Kind: kind, State: jobfmt.JobStateKilled},
			Reservation: res, CommitTimeFill: jobfmt.FillFinishedAt{}, ReleaseShardLease: release,
		}}
	case jobfmt.RestorePause:
		if state == jobfmt.JobStatePaused || state.IsTerminal(kind) {
			return expectedCell{outcome: outcomeNoWrite, rec: rec, effects: oracleNoEffects()}
		}
		if rec.StopSeq == math.MaxUint64 {
			return cellErr(outcomeExhaustedErr)
		}
		newSeq := rec.StopSeq + 1
		out.StopSeq = newSeq
		out.Status = jobfmt.StatusPaused{}
		var res jobfmt.ReservationEffect = jobfmt.NoReservationEffect{}
		if shape == shapeCrossTenant {
			res = jobfmt.SetReservation{Paused: true, StopSeq: newSeq}
		}
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.NoJobEvent{},
			Reservation: res, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: false,
		}}
	case jobfmt.RestoreKill:
		if shape == shapeDDL {
			return cellErr(outcomeStructuralErr)
		}
		if state == jobfmt.JobStateSucceeded || state == jobfmt.JobStateKilled {
			return cellErr(outcomeInvalid)
		}
		if rec.StopSeq == math.MaxUint64 {
			return cellErr(outcomeExhaustedErr)
		}
		out.StopSeq = rec.StopSeq + 1
		out.ProcessedRows = testProcessedRows
		out.Status = jobfmt.StatusKilled{FinishedAt: c.FinishedAt}
		res, release := oracleTerminalDML(shape)
		return expectedCell{outcome: outcomeWrite, rec: out, effects: jobfmt.Effects{
			WriteRecord: true, StateChanged: true, Event: jobfmt.NoJobEvent{},
			Reservation: res, CommitTimeFill: jobfmt.NoCommitTimeFill{}, ReleaseShardLease: release,
		}}
	default:
		panic("unexpected command")
	}
}

func TestTransitionMatrix(t *testing.T) {
	checked := 0
	for _, shape := range allShapes {
		for _, state := range allStates {
			for _, stopSeq := range stopSeqBoundaries {
				headerSeq := satNext(stopSeq)
				for _, mc := range matrixCommands(headerSeq) {
					checked++
					rec := makeMatrixRecord(t, shape, state, stopSeq)
					orig := rec
					want := oracle(rec, shape, state, mc.cmd)
					got, fx, err := jobfmt.Next(rec, mc.cmd)
					if !reflect.DeepEqual(rec, orig) {
						t.Fatalf("%s/%s/seq=%d/%s mutated input record", shape, state, stopSeq, mc.name)
					}
					switch want.outcome {
					case outcomeStructuralErr:
						if err == nil {
							t.Fatalf("%s/%s/seq=%d/%s succeeded, want structural error", shape, state, stopSeq, mc.name)
						}
						if _, isInv := errors.AsType[*jobfmt.InvalidTransitionError](err); isInv {
							t.Fatalf("%s/%s/seq=%d/%s returned InvalidTransitionError %v, want structural error", shape, state, stopSeq, mc.name, err)
						}
						if strings.Contains(err.Error(), "stop_seq exhausted") {
							t.Fatalf("%s/%s/seq=%d/%s err = %q, want non-exhaustion structural error", shape, state, stopSeq, mc.name, err.Error())
						}
					case outcomeExhaustedErr:
						if err == nil {
							t.Fatalf("%s/%s/seq=%d/%s succeeded, want stop_seq exhausted error", shape, state, stopSeq, mc.name)
						}
						if _, isInv := errors.AsType[*jobfmt.InvalidTransitionError](err); isInv {
							t.Fatalf("%s/%s/seq=%d/%s returned InvalidTransitionError %v, want stop_seq exhausted", shape, state, stopSeq, mc.name, err)
						}
						if !strings.Contains(err.Error(), "stop_seq exhausted") {
							t.Fatalf("%s/%s/seq=%d/%s err = %q, want stop_seq exhausted", shape, state, stopSeq, mc.name, err.Error())
						}
					case outcomeInvalid:
						inv, isInv := errors.AsType[*jobfmt.InvalidTransitionError](err)
						if !isInv {
							t.Fatalf("%s/%s/seq=%d/%s err = %v, want *InvalidTransitionError", shape, state, stopSeq, mc.name, err)
						}
						wantInv := &jobfmt.InvalidTransitionError{JobID: rec.ID, Kind: shape.kind(), From: state}
						if *inv != *wantInv {
							t.Fatalf("%s/%s/seq=%d/%s inv = %#v, want %#v", shape, state, stopSeq, mc.name, inv, wantInv)
						}
					case outcomeNoWrite:
						if err != nil {
							t.Fatalf("%s/%s/seq=%d/%s unexpected err: %v", shape, state, stopSeq, mc.name, err)
						}
						if !reflect.DeepEqual(got, want.rec) {
							t.Fatalf("%s/%s/seq=%d/%s got %#v, want unchanged %#v", shape, state, stopSeq, mc.name, got, want.rec)
						}
						if !reflect.DeepEqual(fx, want.effects) {
							t.Fatalf("%s/%s/seq=%d/%s fx = %#v, want %#v", shape, state, stopSeq, mc.name, fx, want.effects)
						}
					case outcomeWrite:
						if err != nil {
							t.Fatalf("%s/%s/seq=%d/%s unexpected err: %v", shape, state, stopSeq, mc.name, err)
						}
						if !reflect.DeepEqual(got, want.rec) {
							t.Fatalf("%s/%s/seq=%d/%s got:\n%#v\nwant:\n%#v", shape, state, stopSeq, mc.name, got, want.rec)
						}
						if !reflect.DeepEqual(fx, want.effects) {
							t.Fatalf("%s/%s/seq=%d/%s fx = %#v, want %#v", shape, state, stopSeq, mc.name, fx, want.effects)
						}
						assertRecordRoundTrips(t, got)
						if fx.CommitTimeFill != (jobfmt.NoCommitTimeFill{}) {
							filled, ferr := fillCommitTime(got, fx.CommitTimeFill, testCommitTime)
							if ferr != nil {
								t.Fatalf("%s/%s/seq=%d/%s FillCommitTime failed: %v", shape, state, stopSeq, mc.name, ferr)
							}
							assertRecordRoundTrips(t, filled)
							switch st := filled.Status.(type) {
							case jobfmt.StatusSucceeded:
								if st.FinishedAt != testCommitTime {
									t.Fatalf("filled FinishedAt = %d, want %d", st.FinishedAt, testCommitTime)
								}
							case jobfmt.StatusFailed:
								if gotFin, ok := st.FinishedAt.Get(); !ok || gotFin != testCommitTime {
									t.Fatalf("filled Failed.FinishedAt = (%d, %t), want (%d, true)", gotFin, ok, testCommitTime)
								}
							case jobfmt.StatusKilled:
								if st.FinishedAt != testCommitTime {
									t.Fatalf("filled Killed.FinishedAt = %d, want %d", st.FinishedAt, testCommitTime)
								}
							case jobfmt.StatusRunning, jobfmt.StatusPaused:
								t.Fatalf("unexpected filled status %T", filled.Status)
							default:
								t.Fatalf("unexpected filled status %T", filled.Status)
							}
						}
					}
				}
			}
		}
	}
	if checked != len(allShapes)*len(allStates)*len(stopSeqBoundaries)*len(matrixCommands(0)) {
		t.Fatalf("checked %d cells, unexpected count", checked)
	}
}

func fillCommitTime(rec jobfmt.JobRecord, fill jobfmt.CommitTimeFill, commitTime ids.EpochMicros) (jobfmt.JobRecord, error) {
	if _, err := jobfmt.EncodeJobRecord(rec); err != nil {
		return jobfmt.JobRecord{}, fmt.Errorf("fill commit time: %w", err)
	}
	out := rec
	switch f := fill.(type) {
	case jobfmt.NoCommitTimeFill:
		return out, nil
	case jobfmt.FillStartedAt:
		out.StartedAt = commitTime
		if f.AlsoFrozenNow {
			dml, ok := out.Spec.(jobfmt.DMLJobSpec)
			if !ok {
				return jobfmt.JobRecord{}, errors.New("fill commit time: AlsoFrozenNow requires DML job spec")
			}
			dml.FrozenNow = commitTime
			out.Spec = dml
		}
	case jobfmt.FillFinishedAt:
		switch st := out.Status.(type) {
		case jobfmt.StatusSucceeded:
			st.FinishedAt = commitTime
			out.Status = st
		case jobfmt.StatusFailed:
			if out.Spec.Kind() != jobfmt.JobKindDDL {
				return jobfmt.JobRecord{}, errors.New("fill commit time: DML FAILED status has no finished_at")
			}
			st.FinishedAt = opt.Some(commitTime)
			out.Status = st
		case jobfmt.StatusKilled:
			st.FinishedAt = commitTime
			out.Status = st
		case jobfmt.StatusRunning, jobfmt.StatusPaused:
			return jobfmt.JobRecord{}, fmt.Errorf("fill commit time: state %s has no finished_at", out.State())
		case nil:
			return jobfmt.JobRecord{}, errors.New("fill commit time: status is nil")
		default:
			return jobfmt.JobRecord{}, fmt.Errorf("fill commit time: unsupported status %T", out.Status)
		}
	case nil:
		return jobfmt.JobRecord{}, errors.New("fill commit time: fill descriptor is nil")
	default:
		return jobfmt.JobRecord{}, fmt.Errorf("fill commit time: unsupported fill descriptor %T", fill)
	}
	if _, err := jobfmt.EncodeJobRecord(out); err != nil {
		return jobfmt.JobRecord{}, fmt.Errorf("fill commit time: %w", err)
	}
	return out, nil
}

func TestStartConstructorsAndFillCommitTime(t *testing.T) {
	id := mustJobID(t, "019512ef-0000-7000-8000-000000000101")
	t.Run("StartDDL", func(t *testing.T) {
		rec, fx, err := jobfmt.StartDDL(jobfmt.DDLStart{
			ID:        id,
			Statement: "START JOB ALTER TABLE public.users ADD INDEX (email)",
			Owner:     testOwner,
			Spec:      jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 7, CatalogVersion: 15},
		})
		if err != nil {
			t.Fatalf("StartDDL failed: %v", err)
		}
		if rec.State() != jobfmt.JobStateRunning || rec.ProcessedRows != 0 || rec.StopSeq != 0 || rec.StartedAt != jobfmt.PlaceholderCommitTime {
			t.Fatalf("unexpected StartDDL record: %#v", rec)
		}
		wantFx := jobfmt.Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             jobfmt.EventStateChanged{ID: id, Kind: jobfmt.JobKindDDL, State: jobfmt.JobStateRunning},
			Reservation:       jobfmt.NoReservationEffect{},
			CommitTimeFill:    jobfmt.FillStartedAt{AlsoFrozenNow: false},
			ReleaseShardLease: false,
		}
		if !reflect.DeepEqual(fx, wantFx) {
			t.Fatalf("StartDDL fx = %#v, want %#v", fx, wantFx)
		}
		assertRecordRoundTrips(t, rec)
		filled, err := fillCommitTime(rec, fx.CommitTimeFill, testCommitTime)
		if err != nil {
			t.Fatalf("FillCommitTime failed: %v", err)
		}
		if filled.StartedAt != testCommitTime {
			t.Fatalf("filled StartedAt = %d, want %d", filled.StartedAt, testCommitTime)
		}
		if rec.StartedAt != jobfmt.PlaceholderCommitTime {
			t.Fatalf("FillCommitTime mutated input StartedAt")
		}
		assertRecordRoundTrips(t, filled)
	})

	for _, tc := range []struct {
		name    string
		scope   jobfmt.DMLScope
		wantRes jobfmt.ReservationEffect
	}{
		{
			name:    "single unbound",
			scope:   jobfmt.DMLSingleTenant{Tenant: testTenantRef, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 2, CredentialTenantBound: false},
			wantRes: jobfmt.NoReservationEffect{},
		},
		{
			name:    "single bound",
			scope:   jobfmt.DMLSingleTenant{Tenant: testTenantRef, Registration: jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: testFenceDigest}, LeaseEpoch: 2, CredentialTenantBound: true},
			wantRes: jobfmt.NoReservationEffect{},
		},
		{
			name:    "global",
			scope:   jobfmt.DMLGlobal{LeaseEpoch: 4},
			wantRes: jobfmt.NoReservationEffect{},
		},
		{
			name:    "cross tenant",
			scope:   jobfmt.DMLCrossTenant{},
			wantRes: jobfmt.SetReservation{Paused: false, StopSeq: 0},
		},
	} {
		t.Run("StartDML/"+tc.name, func(t *testing.T) {
			rec, fx, err := jobfmt.StartDML(jobfmt.DMLStart{
				ID:    id,
				Owner: testOwner,
				Spec: jobfmt.DMLJobSpec{
					Scope:             tc.scope,
					Statement:         jobfmt.DMLUpdate{},
					TargetNamespaceID: opt.Some(ids.ObjectID(1)),
					TargetTableID:     ids.ObjectID(7),
					FrozenNow:         ids.EpochMicros(12345),
				},
			})
			if err != nil {
				t.Fatalf("StartDML failed: %v", err)
			}
			dml := rec.Spec.(jobfmt.DMLJobSpec)
			if rec.Statement != "" || rec.State() != jobfmt.JobStateRunning || rec.ProcessedRows != 0 || rec.StopSeq != 0 {
				t.Fatalf("unexpected StartDML record: %#v", rec)
			}
			if rec.StartedAt != jobfmt.PlaceholderCommitTime || dml.FrozenNow != jobfmt.PlaceholderCommitTime {
				t.Fatalf("timestamps = (%d, %d), want PlaceholderCommitTime", rec.StartedAt, dml.FrozenNow)
			}
			wantFx := jobfmt.Effects{
				WriteRecord:       true,
				StateChanged:      true,
				Event:             jobfmt.EventStateChanged{ID: id, Kind: jobfmt.JobKindDML, State: jobfmt.JobStateRunning},
				Reservation:       tc.wantRes,
				CommitTimeFill:    jobfmt.FillStartedAt{AlsoFrozenNow: true},
				ReleaseShardLease: false,
			}
			if !reflect.DeepEqual(fx, wantFx) {
				t.Fatalf("StartDML fx = %#v, want %#v", fx, wantFx)
			}
			assertRecordRoundTrips(t, rec)
			filled, err := fillCommitTime(rec, fx.CommitTimeFill, testCommitTime)
			if err != nil {
				t.Fatalf("FillCommitTime failed: %v", err)
			}
			filledDML := filled.Spec.(jobfmt.DMLJobSpec)
			if filled.StartedAt != testCommitTime || filledDML.FrozenNow != testCommitTime {
				t.Fatalf("filled timestamps = (%d, %d), want %d", filled.StartedAt, filledDML.FrozenNow, testCommitTime)
			}
			if dml.FrozenNow != jobfmt.PlaceholderCommitTime {
				t.Fatalf("FillCommitTime mutated input FrozenNow")
			}
			assertRecordRoundTrips(t, filled)
		})
	}

	t.Run("FillCommitTime edge cases", func(t *testing.T) {
		ddl := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateRunning, 0)
		dml := makeMatrixRecord(t, shapeGlobal, jobfmt.JobStateRunning, 0)
		dmlFailed := makeMatrixRecord(t, shapeGlobal, jobfmt.JobStateFailed, 1)
		dmlPaused := makeMatrixRecord(t, shapeGlobal, jobfmt.JobStatePaused, 1)

		copied, err := fillCommitTime(ddl, jobfmt.NoCommitTimeFill{}, testCommitTime)
		if err != nil || !reflect.DeepEqual(copied, ddl) {
			t.Fatalf("NoCommitTimeFill = (%#v, %v), want copy unchanged", copied, err)
		}
		origFrozen := dml.Spec.(jobfmt.DMLJobSpec).FrozenNow
		startedOnly, err := fillCommitTime(dml, jobfmt.FillStartedAt{AlsoFrozenNow: false}, testCommitTime)
		if err != nil {
			t.Fatalf("FillStartedAt{false} on DML failed: %v", err)
		}
		if startedOnly.StartedAt != testCommitTime || startedOnly.Spec.(jobfmt.DMLJobSpec).FrozenNow != origFrozen {
			t.Fatalf("FillStartedAt{false} altered FrozenNow: %#v", startedOnly)
		}
		var zeroRec jobfmt.JobRecord
		for _, tc := range []struct {
			name string
			rec  jobfmt.JobRecord
			fill jobfmt.CommitTimeFill
		}{
			{name: "AlsoFrozenNow on DDL", rec: ddl, fill: jobfmt.FillStartedAt{AlsoFrozenNow: true}},
			{name: "FillFinishedAt on RUNNING", rec: ddl, fill: jobfmt.FillFinishedAt{}},
			{name: "FillFinishedAt on PAUSED", rec: dmlPaused, fill: jobfmt.FillFinishedAt{}},
			{name: "FillFinishedAt on DML FAILED", rec: dmlFailed, fill: jobfmt.FillFinishedAt{}},
			{name: "nil fill", rec: ddl, fill: nil},
			{name: "zero record with NoCommitTimeFill", rec: zeroRec, fill: jobfmt.NoCommitTimeFill{}},
		} {
			if _, err := fillCommitTime(tc.rec, tc.fill, testCommitTime); err == nil {
				t.Fatalf("%s succeeded, want structural error", tc.name)
			}
		}
	})
}

func TestDDLHeaderStopSeqValidation(t *testing.T) {
	running := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateRunning, 5)
	paused := makeMatrixRecord(t, shapeDDL, jobfmt.JobStatePaused, 5)
	succeeded := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateSucceeded, 5)
	failed := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateFailed, 5)
	killed := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateKilled, 5)

	for _, tc := range []struct {
		name string
		rec  jobfmt.JobRecord
		cmd  jobfmt.Command
	}{
		{name: "PauseDDL below stop_seq", rec: running, cmd: jobfmt.PauseDDL{HeaderStopSeq: 4}},
		{name: "ResumeDDL below stop_seq", rec: paused, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 4}},
	} {
		_, _, err := jobfmt.Next(tc.rec, tc.cmd)
		if err == nil {
			t.Fatalf("%s succeeded, want structural error", tc.name)
		}
		if _, isInv := errors.AsType[*jobfmt.InvalidTransitionError](err); isInv {
			t.Fatalf("%s returned InvalidTransitionError %v, want structural error", tc.name, err)
		}
	}

	for _, tc := range []struct {
		name    string
		rec     jobfmt.JobRecord
		cmd     jobfmt.Command
		wantSeq uint64
	}{
		{name: "PauseDDL equal stop_seq", rec: running, cmd: jobfmt.PauseDDL{HeaderStopSeq: 5}, wantSeq: 5},
		{name: "PauseDDL higher stop_seq", rec: running, cmd: jobfmt.PauseDDL{HeaderStopSeq: math.MaxUint64}, wantSeq: math.MaxUint64},
		{name: "ResumeDDL equal stop_seq", rec: paused, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 5}, wantSeq: 5},
		{name: "ResumeDDL higher stop_seq", rec: paused, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 12}, wantSeq: 12},
	} {
		got, fx, err := jobfmt.Next(tc.rec, tc.cmd)
		if err != nil {
			t.Fatalf("%s failed: %v", tc.name, err)
		}
		if got.StopSeq != tc.wantSeq || !fx.WriteRecord || !fx.StateChanged {
			t.Fatalf("%s = (seq=%d, fx=%#v), want seq=%d write/changed", tc.name, got.StopSeq, fx, tc.wantSeq)
		}
		assertRecordRoundTrips(t, got)
	}

	for _, tc := range []struct {
		name string
		rec  jobfmt.JobRecord
		cmd  jobfmt.Command
	}{
		{name: "PauseDDL no-write ignores lower header", rec: paused, cmd: jobfmt.PauseDDL{HeaderStopSeq: 0}},
		{name: "ResumeDDL RUNNING no-write ignores lower header", rec: running, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 0}},
		{name: "ResumeDDL SUCCEEDED no-write ignores lower header", rec: succeeded, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 0}},
	} {
		got, fx, err := jobfmt.Next(tc.rec, tc.cmd)
		if err != nil || !reflect.DeepEqual(got, tc.rec) || !reflect.DeepEqual(fx, oracleNoEffects()) {
			t.Fatalf("%s = (%#v, %#v, %v), want no write", tc.name, got, fx, err)
		}
	}

	for _, tc := range []struct {
		name string
		rec  jobfmt.JobRecord
		cmd  jobfmt.Command
	}{
		{name: "PauseDDL invalid state precedes header check", rec: succeeded, cmd: jobfmt.PauseDDL{HeaderStopSeq: 0}},
		{name: "ResumeDDL FAILED invalid state precedes header check", rec: failed, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 0}},
		{name: "ResumeDDL KILLED invalid state precedes header check", rec: killed, cmd: jobfmt.ResumeDDL{HeaderStopSeq: 0}},
	} {
		_, _, err := jobfmt.Next(tc.rec, tc.cmd)
		if _, isInv := errors.AsType[*jobfmt.InvalidTransitionError](err); !isInv {
			t.Fatalf("%s err = %v, want *InvalidTransitionError", tc.name, err)
		}
	}
}

func TestProcessedRowsRule(t *testing.T) {
	for _, tc := range []struct {
		name  string
		shape recordShape
		mkCmd func(opt.Val[uint64]) jobfmt.Command
	}{
		{
			name:  "FailDML single",
			shape: shapeSingleUnbound,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.FailDML{Reason: reasons.InvalidValue, Message: "m", ProcessedRows: p}
			},
		},
		{
			name:  "FailDML global",
			shape: shapeGlobal,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.FailDML{Reason: reasons.InvalidValue, Message: "m", ProcessedRows: p}
			},
		},
		{
			name:  "FailCrossTenantDML",
			shape: shapeCrossTenant,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.FailCrossTenantDML{Reason: reasons.InvalidValue, Message: "m", FailedTenant: opt.None[jobfmt.JobTenantRef](), ProcessedRows: p}
			},
		},
		{
			name:  "Kill DDL",
			shape: shapeDDL,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.Kill{FinishedAt: testFinishedAt, ProcessedRows: p}
			},
		},
		{
			name:  "Kill single",
			shape: shapeSingleBound,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.Kill{FinishedAt: testFinishedAt, ProcessedRows: p}
			},
		},
		{
			name:  "Kill cross",
			shape: shapeCrossTenant,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.Kill{FinishedAt: testFinishedAt, ProcessedRows: p}
			},
		},
		{
			name:  "RestoreKill global",
			shape: shapeGlobal,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.RestoreKill{FinishedAt: testFinishedAt, ProcessedRows: p}
			},
		},
		{
			name:  "RestoreKill cross",
			shape: shapeCrossTenant,
			mkCmd: func(p opt.Val[uint64]) jobfmt.Command {
				return jobfmt.RestoreKill{FinishedAt: testFinishedAt, ProcessedRows: p}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := makeMatrixRecord(t, tc.shape, jobfmt.JobStateRunning, 2)
			for _, p := range []struct {
				name string
				val  opt.Val[uint64]
				want uint64
			}{
				{name: "none preserves", val: opt.None[uint64](), want: testInitialRows},
				{name: "some zero overwrites", val: opt.Some(uint64(0)), want: 0},
				{name: "some value overwrites", val: opt.Some(uint64(123)), want: 123},
			} {
				got, _, err := jobfmt.Next(rec, tc.mkCmd(p.val))
				if err != nil {
					t.Fatalf("%s failed: %v", p.name, err)
				}
				if got.ProcessedRows != p.want {
					t.Fatalf("%s ProcessedRows = %d, want %d", p.name, got.ProcessedRows, p.want)
				}
				assertRecordRoundTrips(t, got)
			}
		})
	}

	rec := makeMatrixRecord(t, shapeDDL, jobfmt.JobStateRunning, 2)
	gotZero, _, err := jobfmt.Next(rec, jobfmt.Succeed{FinishedAt: testFinishedAt, ProcessedRows: 0})
	if err != nil || gotZero.ProcessedRows != 0 {
		t.Fatalf("Succeed(0) = (%d, %v), want (0, nil)", gotZero.ProcessedRows, err)
	}
}

func TestFailureSanitizationAndReasonNormalization(t *testing.T) {
	exactEuro := strings.Repeat("a", jobfmt.MaxFailureMessageBytes-3) + "€"
	splitEuro := strings.Repeat("a", jobfmt.MaxFailureMessageBytes-1) + "€"
	splitEmoji := strings.Repeat("a", jobfmt.MaxFailureMessageBytes-2) + "😀"
	splitTwoByte := strings.Repeat("a", jobfmt.MaxFailureMessageBytes-1) + "é"
	invalidShort := "x\xffy"
	invalidTailExact := strings.Repeat("a", jobfmt.MaxFailureMessageBytes-1) + "\xe2"
	invalidContinuations := strings.Repeat("\x80", jobfmt.MaxFailureMessageBytes+1)

	msgCases := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty defaults to job failed", in: "", want: "job failed"},
		{name: "exact 2048 bytes with 3-byte rune", in: exactEuro, want: exactEuro},
		{name: "3-byte rune straddling limit", in: splitEuro, want: strings.Repeat("a", jobfmt.MaxFailureMessageBytes-1)},
		{name: "4-byte rune straddling limit", in: splitEmoji, want: strings.Repeat("a", jobfmt.MaxFailureMessageBytes-2)},
		{name: "2-byte rune straddling limit", in: splitTwoByte, want: strings.Repeat("a", jobfmt.MaxFailureMessageBytes-1)},
		{name: "invalid UTF-8 byte replaced", in: invalidShort, want: "x\uFFFDy"},
		{name: "invalid trailing byte at exact limit", in: invalidTailExact, want: strings.Repeat("a", jobfmt.MaxFailureMessageBytes-1)},
		{name: "only continuation bytes default to job failed", in: invalidContinuations, want: "job failed"},
	}

	reasonCases := []struct {
		name string
		in   reasons.Error
		want reasons.Error
	}{
		{name: "zero stays zero", in: reasons.Error{}, want: reasons.Error{}},
		{name: "code-only normalized to zero", in: reasons.PermissionDenied, want: reasons.Error{}},
		{name: "defined reason preserved", in: reasons.UniqueViolation, want: reasons.UniqueViolation},
	}

	targets := []struct {
		name  string
		shape recordShape
		mkCmd func(reasons.Error, string) jobfmt.Command
	}{
		{
			name:  "FailDDL",
			shape: shapeDDL,
			mkCmd: func(r reasons.Error, msg string) jobfmt.Command {
				return jobfmt.FailDDL{FinishedAt: testFinishedAt, Reason: r, Message: msg}
			},
		},
		{
			name:  "FailDML",
			shape: shapeSingleUnbound,
			mkCmd: func(r reasons.Error, msg string) jobfmt.Command {
				return jobfmt.FailDML{Reason: r, Message: msg, ProcessedRows: opt.None[uint64]()}
			},
		},
		{
			name:  "FailCrossTenantDML",
			shape: shapeCrossTenant,
			mkCmd: func(r reasons.Error, msg string) jobfmt.Command {
				return jobfmt.FailCrossTenantDML{Reason: r, Message: msg, FailedTenant: opt.Some(testFailedTenant), ProcessedRows: opt.None[uint64]()}
			},
		},
	}

	for _, target := range targets {
		rec := makeMatrixRecord(t, target.shape, jobfmt.JobStateRunning, 1)
		for _, mc := range msgCases {
			for _, rc := range reasonCases {
				t.Run(target.name+"/"+mc.name+"/"+rc.name, func(t *testing.T) {
					got, _, err := jobfmt.Next(rec, target.mkCmd(rc.in, mc.in))
					if err != nil {
						t.Fatalf("Next failed: %v", err)
					}
					st := got.Status.(jobfmt.StatusFailed)
					if !utf8.ValidString(st.Failure.Message) {
						t.Fatalf("message is not valid UTF-8")
					}
					if len(st.Failure.Message) > jobfmt.MaxFailureMessageBytes {
						t.Fatalf("message len = %d, exceeds %d", len(st.Failure.Message), jobfmt.MaxFailureMessageBytes)
					}
					if st.Failure.Message != mc.want {
						t.Fatalf("message len/val = (%d, %q), want (%d, %q)", len(st.Failure.Message), st.Failure.Message, len(mc.want), mc.want)
					}
					if st.Failure.Reason != rc.want {
						t.Fatalf("reason = %v, want %v", st.Failure.Reason, rc.want)
					}
					assertRecordRoundTrips(t, got)
				})
			}
		}
	}
}

func TestResumeSingleTenantValidationAndUnbindFencePreservation(t *testing.T) {
	pausedBound := makeMatrixRecord(t, shapeSingleBound, jobfmt.JobStatePaused, 4)
	gotUnbound, fx, err := jobfmt.Next(pausedBound, jobfmt.ResumeSingleTenantDML{Registration: jobfmt.DMLRegistrationUnbound{}})
	if err != nil {
		t.Fatalf("resume to unbound failed: %v", err)
	}
	sc := gotUnbound.Spec.(jobfmt.DMLJobSpec).Scope.(jobfmt.DMLSingleTenant)
	if _, ok := sc.Registration.(jobfmt.DMLRegistrationUnbound); !ok || gotUnbound.StopSeq != 4 || !fx.WriteRecord || !fx.StateChanged {
		t.Fatalf("unexpected unbound resume: %#v %#v", gotUnbound, fx)
	}
	assertRecordRoundTrips(t, gotUnbound)

	for _, bad := range []jobfmt.DMLRegistrationScope{
		nil,
		jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: [sha256.Size]byte{}},
	} {
		if _, _, err := jobfmt.Next(pausedBound, jobfmt.ResumeSingleTenantDML{Registration: bad}); err == nil {
			t.Fatalf("ResumeSingleTenantDML(%#v) succeeded, want structural error", bad)
		}
	}

	failedBound := makeMatrixRecord(t, shapeSingleBound, jobfmt.JobStateFailed, 6)
	gotUnboundFail, fxFail, err := jobfmt.Next(failedBound, jobfmt.UnbindFence{})
	if err != nil {
		t.Fatalf("UnbindFence on bound FAILED failed: %v", err)
	}
	if !reflect.DeepEqual(gotUnboundFail.Status, failedBound.Status) || gotUnboundFail.StopSeq != 6 || !fxFail.WriteRecord || fxFail.StateChanged || fxFail.Event != (jobfmt.NoJobEvent{}) {
		t.Fatalf("UnbindFence on bound FAILED = (%#v, %#v)", gotUnboundFail, fxFail)
	}
	assertRecordRoundTrips(t, gotUnboundFail)
}

func TestMalformedInputsAndErrorPrivacy(t *testing.T) {
	secretSQL := "START JOB ALTER TABLE secret_tbl ADD INDEX (secret_col)"
	secretTenant := "secret-tenant-xyz"
	secretSubject := "secret-jwt-subject-xyz"
	secretMsg := "secret-failure-value-xyz"

	badOwner := testOwner
	badOwner.Credential = jobfmt.JWTCredential{IssuerName: "idp", Subject: secretSubject}
	badOwner.Origin = nil

	if _, _, err := jobfmt.StartDDL(jobfmt.DDLStart{
		ID:        mustJobID(t, "019512ef-0000-7000-8000-000000000202"),
		Statement: secretSQL,
		Owner:     badOwner,
		Spec:      jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 7, CatalogVersion: 1},
	}); err == nil {
		t.Fatal("StartDDL with nil origin succeeded")
	} else {
		for _, leak := range []string{secretSQL, secretSubject} {
			if strings.Contains(err.Error(), leak) {
				t.Fatalf("StartDDL err %q leaked %q", err.Error(), leak)
			}
		}
	}

	badDMLOwner := testOwner
	badDMLOwner.Credential = jobfmt.JWTCredential{IssuerName: "idp", Subject: secretSubject}
	if _, _, err := jobfmt.StartDML(jobfmt.DMLStart{
		ID:    mustJobID(t, "019512ef-0000-7000-8000-000000000203"),
		Owner: badDMLOwner,
		Spec: jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: 1, ID: secretTenant, TypeName: opt.None[string]()},
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            0,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(ids.ObjectID(1)),
			TargetTableID:     ids.ObjectID(7),
			FrozenNow:         0,
		},
	}); err == nil {
		t.Fatal("StartDML with zero lease epoch succeeded")
	} else {
		for _, leak := range []string{secretTenant, secretSubject} {
			if strings.Contains(err.Error(), leak) {
				t.Fatalf("StartDML err %q leaked %q", err.Error(), leak)
			}
		}
	}

	crossRunning := makeMatrixRecord(t, shapeCrossTenant, jobfmt.JobStateRunning, 1)
	if _, _, err := jobfmt.Next(crossRunning, jobfmt.FailCrossTenantDML{
		Reason:        reasons.UniqueViolation,
		Message:       secretMsg,
		FailedTenant:  opt.Some(jobfmt.JobTenantRef{TypeID: 0, ID: secretTenant, TypeName: opt.None[string]()}),
		ProcessedRows: opt.None[uint64](),
	}); err == nil {
		t.Fatal("FailCrossTenantDML with invalid tenant type ID succeeded")
	} else {
		for _, leak := range []string{secretMsg, secretTenant} {
			if strings.Contains(err.Error(), leak) {
				t.Fatalf("Next err %q leaked %q", err.Error(), leak)
			}
		}
	}

	var zeroRec jobfmt.JobRecord
	for _, tc := range []struct {
		name string
		rec  jobfmt.JobRecord
		cmd  jobfmt.Command
	}{
		{name: "zero record", rec: zeroRec, cmd: jobfmt.PauseDML{}},
		{name: "nil command", rec: crossRunning, cmd: nil},
	} {
		if _, _, err := jobfmt.Next(tc.rec, tc.cmd); err == nil {
			t.Fatalf("%s succeeded, want error", tc.name)
		}
	}

	var nilInv *jobfmt.InvalidTransitionError
	if nilInv.Error() == "" {
		t.Fatal("nil InvalidTransitionError.Error() is empty")
	}
	inv := &jobfmt.InvalidTransitionError{JobID: crossRunning.ID, Kind: jobfmt.JobKindDML, From: jobfmt.JobStateKilled}
	if !strings.Contains(inv.Error(), crossRunning.ID.String()) || !strings.Contains(inv.Error(), "DML") || !strings.Contains(inv.Error(), "KILLED") {
		t.Fatalf("InvalidTransitionError.Error() = %q", inv.Error())
	}
}

func TestNextRejectsMalformedRecordOnNoWrite(t *testing.T) {
	for _, tc := range []struct {
		name  string
		shape recordShape
		state jobfmt.JobState
		cmd   jobfmt.Command
	}{
		{name: "DDL PAUSED RestorePause", shape: shapeDDL, state: jobfmt.JobStatePaused, cmd: jobfmt.RestorePause{}},
		{name: "DML PAUSED PauseDML", shape: shapeGlobal, state: jobfmt.JobStatePaused, cmd: jobfmt.PauseDML{}},
		{name: "cross-tenant FAILED StopCrossTenantDML", shape: shapeCrossTenant, state: jobfmt.JobStateFailed, cmd: jobfmt.StopCrossTenantDML{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := makeMatrixRecord(t, tc.shape, tc.state, 1)
			rec.ID = ids.JobID{}
			if _, _, err := jobfmt.Next(rec, tc.cmd); err == nil {
				t.Fatalf("Next accepted a record with a zero job ID on no-write cell %s", tc.name)
			}
		})
	}
}
