package jobfmt

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// PlaceholderCommitTime marks a commit timestamp placeholder stored before
// FillCommitTime replaces it with the committed timestamp.
const PlaceholderCommitTime = ids.EpochMicros(math.MaxInt64)

const defaultFailureMessage = "job failed"

// JobEvent is the sealed set of structured event descriptors emitted when a
// job transition commits.
//
//sumtype:decl
type JobEvent interface {
	jobEvent()
}

// NoJobEvent indicates that no job lifecycle event should be emitted.
type NoJobEvent struct{}

func (NoJobEvent) jobEvent() {}

// EventStateChanged requests emission of a job state-change event.
//
//exhaustruct:enforce
type EventStateChanged struct {
	ID    ids.JobID
	Kind  JobKind
	State JobState
}

func (EventStateChanged) jobEvent() {}

// EventFailed requests emission of a job-failed event.
//
//exhaustruct:enforce
type EventFailed struct {
	ID   ids.JobID
	Kind JobKind
}

func (EventFailed) jobEvent() {}

// ReservationEffect is the sealed set of cross-tenant DML slot reservation
// mutations that the caller must apply. It can be non-empty even when
// Effects.WriteRecord is false (for example, StopCrossTenantDML on FAILED).
//
//sumtype:decl
type ReservationEffect interface {
	reservationEffect()
}

// NoReservationEffect leaves cross-tenant DML reservations unchanged.
type NoReservationEffect struct{}

func (NoReservationEffect) reservationEffect() {}

// SetReservation updates the cross-tenant DML reservation paused flag and
// StopSeq on the job's slot tables.
//
//exhaustruct:enforce
type SetReservation struct {
	Paused  bool
	StopSeq uint64
}

func (SetReservation) reservationEffect() {}

// ClearReservation removes the cross-tenant DML reservation from the job's
// slot tables.
type ClearReservation struct{}

func (ClearReservation) reservationEffect() {}

// CommitTimeFill is the sealed set of timestamp placeholders that
// FillCommitTime replaces with the committed timestamp.
//
//sumtype:decl
type CommitTimeFill interface {
	commitTimeFill()
}

// NoCommitTimeFill leaves all timestamps on the record unchanged.
type NoCommitTimeFill struct{}

func (NoCommitTimeFill) commitTimeFill() {}

// FillStartedAt replaces JobRecord.StartedAt, and also replaces
// DMLJobSpec.FrozenNow when AlsoFrozenNow is true.
//
//exhaustruct:enforce
type FillStartedAt struct {
	AlsoFrozenNow bool
}

func (FillStartedAt) commitTimeFill() {}

// FillFinishedAt replaces FinishedAt on StatusSucceeded, DDL StatusFailed, or
// StatusKilled.
type FillFinishedAt struct{}

func (FillFinishedAt) commitTimeFill() {}

// Command is the sealed set of state transitions applied by Next.
//
//sumtype:decl
type Command interface {
	jobCommand()
}

// PauseDDL pauses a DDL job using the StopSeq produced when pausing its
// pending DDL header.
//
//exhaustruct:enforce
type PauseDDL struct {
	HeaderStopSeq uint64
}

func (PauseDDL) jobCommand() {}

// ResumeDDL resumes a DDL job using the StopSeq produced when unpausing its
// pending DDL header.
//
//exhaustruct:enforce
type ResumeDDL struct {
	HeaderStopSeq uint64
}

func (ResumeDDL) jobCommand() {}

// PauseDML pauses a DML job of any scope.
type PauseDML struct{}

func (PauseDML) jobCommand() {}

// StopCrossTenantDML stops a cross-tenant DML job and requests paused
// reservations on its slot tables.
type StopCrossTenantDML struct{}

func (StopCrossTenantDML) jobCommand() {}

// ResumeSingleTenantDML resumes a single-tenant DML job with the given fence
// registration scope.
//
//exhaustruct:enforce
type ResumeSingleTenantDML struct {
	Registration DMLRegistrationScope
}

func (ResumeSingleTenantDML) jobCommand() {}

// ResumeGlobalDML resumes a global DML job.
type ResumeGlobalDML struct{}

func (ResumeGlobalDML) jobCommand() {}

// ResumeCrossTenantDML resumes a cross-tenant DML job and unpauses its slot
// reservations.
type ResumeCrossTenantDML struct{}

func (ResumeCrossTenantDML) jobCommand() {}

// UnbindFence removes a bound tenant fence digest from a single-tenant DML
// job.
type UnbindFence struct{}

func (UnbindFence) jobCommand() {}

// Succeed moves a RUNNING DDL or DML job to StatusSucceeded.
//
//exhaustruct:enforce
type Succeed struct {
	FinishedAt    ids.EpochMicros
	ProcessedRows uint64
}

func (Succeed) jobCommand() {}

// FailDDL moves a RUNNING DDL job to terminal StatusFailed.
//
//exhaustruct:enforce
type FailDDL struct {
	FinishedAt ids.EpochMicros
	Reason     reasons.Error
	Message    string
}

func (FailDDL) jobCommand() {}

// FailDML moves a RUNNING single-tenant or global DML job to resumable
// StatusFailed while keeping its shard lease held.
//
//exhaustruct:enforce
type FailDML struct {
	Reason        reasons.Error
	Message       string
	ProcessedRows opt.Val[uint64]
}

func (FailDML) jobCommand() {}

// FailCrossTenantDML moves a RUNNING cross-tenant DML job to resumable
// StatusFailed and pauses its slot reservations.
//
//exhaustruct:enforce
type FailCrossTenantDML struct {
	Reason        reasons.Error
	Message       string
	FailedTenant  opt.Val[JobTenantRef]
	ProcessedRows opt.Val[uint64]
}

func (FailCrossTenantDML) jobCommand() {}

// Kill moves a RUNNING, PAUSED, or DML FAILED job to StatusKilled.
//
//exhaustruct:enforce
type Kill struct {
	FinishedAt    ids.EpochMicros
	ProcessedRows opt.Val[uint64]
}

func (Kill) jobCommand() {}

// RestorePause pauses active jobs during offline restore or clone fixup. It
// rejects math.MaxUint64 StopSeq only when a record actually transitions.
type RestorePause struct{}

func (RestorePause) jobCommand() {}

// RestoreKill kills a non-terminal DML job during offline restore or clone
// fixup, rejecting math.MaxUint64 StopSeq.
//
//exhaustruct:enforce
type RestoreKill struct {
	FinishedAt    ids.EpochMicros
	ProcessedRows opt.Val[uint64]
}

func (RestoreKill) jobCommand() {}

// Effects describes the side effects that a caller must apply for a job
// transition returned by StartDDL, StartDML, or Next. Each field applies
// independently; Reservation can be non-empty even when WriteRecord is false
// (for example, StopCrossTenantDML on FAILED).
//
//exhaustruct:enforce
type Effects struct {
	WriteRecord       bool
	StateChanged      bool
	Event             JobEvent
	Reservation       ReservationEffect
	CommitTimeFill    CommitTimeFill
	ReleaseShardLease bool
}

// DDLStart holds the inputs required to construct a new DDL JobRecord.
//
//exhaustruct:enforce
type DDLStart struct {
	ID        ids.JobID
	Statement string
	Owner     JobOwner
	Spec      DDLJobSpec
}

// DMLStart holds the inputs required to construct a new DML JobRecord.
// Spec.FrozenNow is overwritten with PlaceholderCommitTime.
//
//exhaustruct:enforce
type DMLStart struct {
	ID    ids.JobID
	Owner JobOwner
	Spec  DMLJobSpec
}

// InvalidTransitionError reports a lifecycle state cell that rejects the
// requested transition command.
//
//exhaustruct:enforce
type InvalidTransitionError struct {
	JobID ids.JobID
	Kind  JobKind
	From  JobState
}

// Error implements error without including statements, identities, or failure
// messages.
func (e *InvalidTransitionError) Error() string {
	if e == nil {
		return "invalid job state transition"
	}
	return fmt.Sprintf("invalid job state transition: job %s (%s) in state %s", e.JobID, e.Kind, e.From)
}

// StartDDL creates a validated RUNNING DDL JobRecord with PlaceholderCommitTime
// and returns its required commit effects.
func StartDDL(in DDLStart) (JobRecord, Effects, error) {
	rec := JobRecord{
		ID:            in.ID,
		Statement:     in.Statement,
		Status:        StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     PlaceholderCommitTime,
		StopSeq:       0,
		Owner:         in.Owner,
		Spec:          in.Spec,
	}
	if _, err := EncodeJobRecord(rec); err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("start DDL job: %w", err)
	}
	return rec, Effects{
		WriteRecord:       true,
		StateChanged:      true,
		Event:             EventStateChanged{ID: rec.ID, Kind: JobKindDDL, State: JobStateRunning},
		Reservation:       NoReservationEffect{},
		CommitTimeFill:    FillStartedAt{AlsoFrozenNow: false},
		ReleaseShardLease: false,
	}, nil
}

// StartDML creates a validated RUNNING DML JobRecord with PlaceholderCommitTime
// for both StartedAt and Spec.FrozenNow, returning its required commit effects.
func StartDML(in DMLStart) (JobRecord, Effects, error) {
	spec := in.Spec
	spec.FrozenNow = PlaceholderCommitTime
	rec := JobRecord{
		ID:            in.ID,
		Statement:     "",
		Status:        StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     PlaceholderCommitTime,
		StopSeq:       0,
		Owner:         in.Owner,
		Spec:          spec,
	}
	if _, err := EncodeJobRecord(rec); err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("start DML job: %w", err)
	}
	res, err := dmlReservationEffect(spec.Scope, false, 0)
	if err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("start DML job: %w", err)
	}
	return rec, Effects{
		WriteRecord:       true,
		StateChanged:      true,
		Event:             EventStateChanged{ID: rec.ID, Kind: JobKindDML, State: JobStateRunning},
		Reservation:       res,
		CommitTimeFill:    FillStartedAt{AlsoFrozenNow: true},
		ReleaseShardLease: false,
	}, nil
}

// FillCommitTime returns a validated copy of rec with commitTime applied
// according to fill.
func FillCommitTime(rec JobRecord, fill CommitTimeFill, commitTime ids.EpochMicros) (JobRecord, error) {
	if _, err := EncodeJobRecord(rec); err != nil {
		return JobRecord{}, fmt.Errorf("fill commit time: %w", err)
	}
	out := rec
	switch f := fill.(type) {
	case NoCommitTimeFill:
		return out, nil
	case FillStartedAt:
		out.StartedAt = commitTime
		if f.AlsoFrozenNow {
			dml, ok := out.Spec.(DMLJobSpec)
			if !ok {
				return JobRecord{}, errors.New("fill commit time: AlsoFrozenNow requires DML job spec")
			}
			dml.FrozenNow = commitTime
			out.Spec = dml
		}
	case FillFinishedAt:
		switch st := out.Status.(type) {
		case StatusSucceeded:
			st.FinishedAt = commitTime
			out.Status = st
		case StatusFailed:
			if out.Spec.Kind() != JobKindDDL {
				return JobRecord{}, errors.New("fill commit time: DML FAILED status has no finished_at")
			}
			st.FinishedAt = opt.Some(commitTime)
			out.Status = st
		case StatusKilled:
			st.FinishedAt = commitTime
			out.Status = st
		case StatusRunning, StatusPaused:
			return JobRecord{}, fmt.Errorf("fill commit time: state %s has no finished_at", out.State())
		case nil:
			return JobRecord{}, errors.New("fill commit time: status is nil")
		default:
			return JobRecord{}, fmt.Errorf("fill commit time: unsupported status %T", out.Status)
		}
	case nil:
		return JobRecord{}, errors.New("fill commit time: fill descriptor is nil")
	default:
		return JobRecord{}, fmt.Errorf("fill commit time: unsupported fill descriptor %T", fill)
	}
	if _, err := EncodeJobRecord(out); err != nil {
		return JobRecord{}, fmt.Errorf("fill commit time: %w", err)
	}
	return out, nil
}

// Next validates rec, applies cmd according to the job lifecycle transition
// matrix, validates any written result for encoding, and returns the updated
// record with its declarative side effects.
func Next(rec JobRecord, cmd Command) (JobRecord, Effects, error) {
	if _, err := EncodeJobRecord(rec); err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("job transition: %w", err)
	}
	switch c := cmd.(type) {
	case PauseDDL:
		return applyPauseDDL(rec, c)
	case ResumeDDL:
		return applyResumeDDL(rec, c)
	case PauseDML:
		return applyPauseDML(rec)
	case StopCrossTenantDML:
		return applyStopCrossTenantDML(rec)
	case ResumeSingleTenantDML:
		return applyResumeSingleTenantDML(rec, c)
	case ResumeGlobalDML:
		return applyResumeGlobalDML(rec)
	case ResumeCrossTenantDML:
		return applyResumeCrossTenantDML(rec)
	case UnbindFence:
		return applyUnbindFence(rec)
	case Succeed:
		return applySucceed(rec, c)
	case FailDDL:
		return applyFailDDL(rec, c)
	case FailDML:
		return applyFailDML(rec, c)
	case FailCrossTenantDML:
		return applyFailCrossTenantDML(rec, c)
	case Kill:
		return applyKill(rec, c)
	case RestorePause:
		return applyRestorePause(rec)
	case RestoreKill:
		return applyRestoreKill(rec, c)
	case nil:
		return JobRecord{}, Effects{}, errors.New("job transition: command is nil")
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job transition: unsupported command %T", cmd)
	}
}

func applyPauseDDL(rec JobRecord, cmd PauseDDL) (JobRecord, Effects, error) {
	if err := requireDDL(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusRunning:
		if cmd.HeaderStopSeq < rec.StopSeq {
			return JobRecord{}, Effects{}, fmt.Errorf("job %s: header stop_seq %d is below record stop_seq %d", rec.ID, cmd.HeaderStopSeq, rec.StopSeq)
		}
		out := rec
		out.StopSeq = cmd.HeaderStopSeq
		out.Status = StatusPaused{}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDDL, State: JobStatePaused},
			Reservation:       NoReservationEffect{},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusPaused:
		return rec, noEffects(), nil
	case StatusSucceeded, StatusFailed, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyResumeDDL(rec JobRecord, cmd ResumeDDL) (JobRecord, Effects, error) {
	if err := requireDDL(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusPaused:
		if cmd.HeaderStopSeq < rec.StopSeq {
			return JobRecord{}, Effects{}, fmt.Errorf("job %s: header stop_seq %d is below record stop_seq %d", rec.ID, cmd.HeaderStopSeq, rec.StopSeq)
		}
		out := rec
		out.StopSeq = cmd.HeaderStopSeq
		out.Status = StatusRunning{}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDDL, State: JobStateRunning},
			Reservation:       NoReservationEffect{},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusRunning, StatusSucceeded:
		return rec, noEffects(), nil
	case StatusFailed, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyPauseDML(rec JobRecord) (JobRecord, Effects, error) {
	dml, err := requireDML(rec.Spec)
	if err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusRunning:
		newSeq := satAddOne(rec.StopSeq)
		out := rec
		out.StopSeq = newSeq
		out.Status = StatusPaused{}
		res, err := dmlReservationEffect(dml.Scope, true, newSeq)
		if err != nil {
			return JobRecord{}, Effects{}, fmt.Errorf("job %s: %w", rec.ID, err)
		}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDML, State: JobStatePaused},
			Reservation:       res,
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusPaused:
		return rec, noEffects(), nil
	case StatusFailed, StatusSucceeded, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyStopCrossTenantDML(rec JobRecord) (JobRecord, Effects, error) {
	if err := requireCrossTenantDML(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusRunning:
		newSeq := satAddOne(rec.StopSeq)
		out := rec
		out.StopSeq = newSeq
		out.Status = StatusPaused{}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDML, State: JobStatePaused},
			Reservation:       SetReservation{Paused: true, StopSeq: newSeq},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusPaused:
		newSeq := satAddOne(rec.StopSeq)
		out := rec
		out.StopSeq = newSeq
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      false,
			Event:             NoJobEvent{},
			Reservation:       SetReservation{Paused: true, StopSeq: newSeq},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusFailed:
		return rec, Effects{
			WriteRecord:       false,
			StateChanged:      false,
			Event:             NoJobEvent{},
			Reservation:       SetReservation{Paused: true, StopSeq: rec.StopSeq},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		}, nil
	case StatusSucceeded, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyResumeSingleTenantDML(rec JobRecord, cmd ResumeSingleTenantDML) (JobRecord, Effects, error) {
	dml, sc, err := requireSingleTenantDML(rec.Spec)
	if err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusPaused, StatusFailed:
		sc.Registration = cmd.Registration
		dml.Scope = sc
		out := rec
		out.Spec = dml
		out.Status = StatusRunning{}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDML, State: JobStateRunning},
			Reservation:       NoReservationEffect{},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusRunning, StatusSucceeded:
		return rec, noEffects(), nil
	case StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyResumeGlobalDML(rec JobRecord) (JobRecord, Effects, error) {
	if err := requireGlobalDML(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusPaused, StatusFailed:
		out := rec
		out.Status = StatusRunning{}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDML, State: JobStateRunning},
			Reservation:       NoReservationEffect{},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusRunning, StatusSucceeded:
		return rec, noEffects(), nil
	case StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyResumeCrossTenantDML(rec JobRecord) (JobRecord, Effects, error) {
	if err := requireCrossTenantDML(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusPaused, StatusFailed:
		newSeq := satAddOne(rec.StopSeq)
		out := rec
		out.StopSeq = newSeq
		out.Status = StatusRunning{}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: JobKindDML, State: JobStateRunning},
			Reservation:       SetReservation{Paused: false, StopSeq: newSeq},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusRunning, StatusSucceeded:
		return rec, noEffects(), nil
	case StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyUnbindFence(rec JobRecord) (JobRecord, Effects, error) {
	dml, sc, err := requireSingleTenantDML(rec.Spec)
	if err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch sc.Registration.(type) {
	case DMLRegistrationUnbound:
		return rec, noEffects(), nil
	case DMLRegistrationBoundTenant:
		sc.Registration = DMLRegistrationUnbound{}
		dml.Scope = sc
		switch rec.Status.(type) {
		case StatusRunning:
			out := rec
			out.Spec = dml
			out.StopSeq = satAddOne(rec.StopSeq)
			out.Status = StatusPaused{}
			return finishWrite(out, Effects{
				WriteRecord:       true,
				StateChanged:      true,
				Event:             EventStateChanged{ID: out.ID, Kind: JobKindDML, State: JobStatePaused},
				Reservation:       NoReservationEffect{},
				CommitTimeFill:    NoCommitTimeFill{},
				ReleaseShardLease: false,
			})
		case StatusPaused, StatusFailed:
			out := rec
			out.Spec = dml
			return finishWrite(out, Effects{
				WriteRecord:       true,
				StateChanged:      false,
				Event:             NoJobEvent{},
				Reservation:       NoReservationEffect{},
				CommitTimeFill:    NoCommitTimeFill{},
				ReleaseShardLease: false,
			})
		case StatusSucceeded, StatusKilled:
			return JobRecord{}, Effects{}, invalidTransition(rec)
		default:
			return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
		}
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported DML registration scope %T", rec.ID, sc.Registration)
	}
}

func applySucceed(rec JobRecord, cmd Succeed) (JobRecord, Effects, error) {
	switch rec.Status.(type) {
	case StatusRunning:
		out := rec
		out.ProcessedRows = cmd.ProcessedRows
		out.Status = StatusSucceeded{FinishedAt: cmd.FinishedAt}
		res, release, err := terminalDMLEffects(rec.Spec)
		if err != nil {
			return JobRecord{}, Effects{}, fmt.Errorf("job %s: %w", rec.ID, err)
		}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventStateChanged{ID: out.ID, Kind: rec.Spec.Kind(), State: JobStateSucceeded},
			Reservation:       res,
			CommitTimeFill:    FillFinishedAt{},
			ReleaseShardLease: release,
		})
	case StatusPaused, StatusSucceeded, StatusFailed, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyFailDDL(rec JobRecord, cmd FailDDL) (JobRecord, Effects, error) {
	if err := requireDDL(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusRunning:
		out := rec
		out.Status = StatusFailed{
			FinishedAt:   opt.Some(cmd.FinishedAt),
			Failure:      sanitizeFailure(cmd.Reason, cmd.Message),
			FailedTenant: opt.None[JobTenantRef](),
		}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventFailed{ID: out.ID, Kind: JobKindDDL},
			Reservation:       NoReservationEffect{},
			CommitTimeFill:    FillFinishedAt{},
			ReleaseShardLease: false,
		})
	case StatusPaused, StatusSucceeded, StatusFailed, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyFailDML(rec JobRecord, cmd FailDML) (JobRecord, Effects, error) {
	dml, err := requireDML(rec.Spec)
	if err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch dml.Scope.(type) {
	case DMLSingleTenant, DMLGlobal:
	case DMLCrossTenant:
		return JobRecord{}, Effects{}, errors.New("FailDML does not apply to cross-tenant DML jobs")
	case nil:
		return JobRecord{}, Effects{}, fmt.Errorf("unsupported DML job scope %T", dml.Scope)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("unsupported DML job scope %T", dml.Scope)
	}
	switch rec.Status.(type) {
	case StatusRunning:
		out := rec
		out.StopSeq = satAddOne(rec.StopSeq)
		if n, ok := cmd.ProcessedRows.Get(); ok {
			out.ProcessedRows = n
		}
		out.Status = StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      sanitizeFailure(cmd.Reason, cmd.Message),
			FailedTenant: opt.None[JobTenantRef](),
		}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventFailed{ID: out.ID, Kind: JobKindDML},
			Reservation:       NoReservationEffect{},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusPaused, StatusSucceeded, StatusFailed, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyFailCrossTenantDML(rec JobRecord, cmd FailCrossTenantDML) (JobRecord, Effects, error) {
	if err := requireCrossTenantDML(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusRunning:
		newSeq := satAddOne(rec.StopSeq)
		out := rec
		out.StopSeq = newSeq
		if n, ok := cmd.ProcessedRows.Get(); ok {
			out.ProcessedRows = n
		}
		out.Status = StatusFailed{
			FinishedAt:   opt.None[ids.EpochMicros](),
			Failure:      sanitizeFailure(cmd.Reason, cmd.Message),
			FailedTenant: cmd.FailedTenant,
		}
		return finishWrite(out, Effects{
			WriteRecord:       true,
			StateChanged:      true,
			Event:             EventFailed{ID: out.ID, Kind: JobKindDML},
			Reservation:       SetReservation{Paused: true, StopSeq: newSeq},
			CommitTimeFill:    NoCommitTimeFill{},
			ReleaseShardLease: false,
		})
	case StatusPaused, StatusSucceeded, StatusFailed, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
}

func applyKill(rec JobRecord, cmd Kill) (JobRecord, Effects, error) {
	switch rec.Status.(type) {
	case StatusKilled:
		return rec, noEffects(), nil
	case StatusSucceeded:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	case StatusFailed:
		if rec.Spec.Kind() == JobKindDDL {
			return JobRecord{}, Effects{}, invalidTransition(rec)
		}
	case StatusRunning, StatusPaused:
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
	out := rec
	out.StopSeq = satAddOne(rec.StopSeq)
	if n, ok := cmd.ProcessedRows.Get(); ok {
		out.ProcessedRows = n
	}
	out.Status = StatusKilled{FinishedAt: cmd.FinishedAt}
	res, release, err := terminalDMLEffects(rec.Spec)
	if err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: %w", rec.ID, err)
	}
	return finishWrite(out, Effects{
		WriteRecord:       true,
		StateChanged:      true,
		Event:             EventStateChanged{ID: out.ID, Kind: rec.Spec.Kind(), State: JobStateKilled},
		Reservation:       res,
		CommitTimeFill:    FillFinishedAt{},
		ReleaseShardLease: release,
	})
}

func applyRestorePause(rec JobRecord) (JobRecord, Effects, error) {
	// Check no-write outcomes before StopSeq exhaustion so already-paused or
	// terminal records at math.MaxUint64 remain clean no-ops.
	switch rec.Status.(type) {
	case StatusPaused, StatusSucceeded, StatusKilled:
		return rec, noEffects(), nil
	case StatusFailed:
		if rec.Spec.Kind() == JobKindDDL {
			return rec, noEffects(), nil
		}
	case StatusRunning:
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
	newSeq, err := checkedAddOne(rec)
	if err != nil {
		return JobRecord{}, Effects{}, err
	}
	out := rec
	out.StopSeq = newSeq
	out.Status = StatusPaused{}
	var res ReservationEffect
	switch sp := rec.Spec.(type) {
	case DDLJobSpec:
		res = NoReservationEffect{}
	case DMLJobSpec:
		var rerr error
		res, rerr = dmlReservationEffect(sp.Scope, true, newSeq)
		if rerr != nil {
			return JobRecord{}, Effects{}, fmt.Errorf("job %s: %w", rec.ID, rerr)
		}
	case nil:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported job spec %T", rec.ID, rec.Spec)
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported job spec %T", rec.ID, rec.Spec)
	}
	return finishWrite(out, Effects{
		WriteRecord:       true,
		StateChanged:      true,
		Event:             NoJobEvent{},
		Reservation:       res,
		CommitTimeFill:    NoCommitTimeFill{},
		ReleaseShardLease: false,
	})
}

func applyRestoreKill(rec JobRecord, cmd RestoreKill) (JobRecord, Effects, error) {
	if _, err := requireDML(rec.Spec); err != nil {
		return JobRecord{}, Effects{}, err
	}
	switch rec.Status.(type) {
	case StatusSucceeded, StatusKilled:
		return JobRecord{}, Effects{}, invalidTransition(rec)
	case StatusRunning, StatusPaused, StatusFailed:
	default:
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: unsupported status %T", rec.ID, rec.Status)
	}
	newSeq, err := checkedAddOne(rec)
	if err != nil {
		return JobRecord{}, Effects{}, err
	}
	out := rec
	out.StopSeq = newSeq
	if n, ok := cmd.ProcessedRows.Get(); ok {
		out.ProcessedRows = n
	}
	out.Status = StatusKilled{FinishedAt: cmd.FinishedAt}
	res, release, err := terminalDMLEffects(rec.Spec)
	if err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("job %s: %w", rec.ID, err)
	}
	return finishWrite(out, Effects{
		WriteRecord:       true,
		StateChanged:      true,
		Event:             NoJobEvent{},
		Reservation:       res,
		CommitTimeFill:    NoCommitTimeFill{},
		ReleaseShardLease: release,
	})
}

func finishWrite(out JobRecord, fx Effects) (JobRecord, Effects, error) {
	if _, err := EncodeJobRecord(out); err != nil {
		return JobRecord{}, Effects{}, fmt.Errorf("job transition: %w", err)
	}
	return out, fx, nil
}

func noEffects() Effects {
	return Effects{
		WriteRecord:       false,
		StateChanged:      false,
		Event:             NoJobEvent{},
		Reservation:       NoReservationEffect{},
		CommitTimeFill:    NoCommitTimeFill{},
		ReleaseShardLease: false,
	}
}

func invalidTransition(rec JobRecord) error {
	return &InvalidTransitionError{
		JobID: rec.ID,
		Kind:  rec.Spec.Kind(),
		From:  rec.State(),
	}
}

func satAddOne(seq uint64) uint64 {
	return min(seq, math.MaxUint64-1) + 1
}

func checkedAddOne(rec JobRecord) (uint64, error) {
	if rec.StopSeq == math.MaxUint64 {
		return 0, fmt.Errorf("job %s: stop_seq exhausted", rec.ID)
	}
	return rec.StopSeq + 1, nil
}

func dmlReservationEffect(scope DMLScope, paused bool, stopSeq uint64) (ReservationEffect, error) {
	switch scope.(type) {
	case DMLCrossTenant:
		return SetReservation{Paused: paused, StopSeq: stopSeq}, nil
	case DMLSingleTenant, DMLGlobal:
		return NoReservationEffect{}, nil
	case nil:
	}
	return nil, fmt.Errorf("unsupported DML job scope %T", scope)
}

func terminalDMLEffects(spec JobSpec) (ReservationEffect, bool, error) {
	switch sp := spec.(type) {
	case DDLJobSpec:
		return NoReservationEffect{}, false, nil
	case DMLJobSpec:
		switch sp.Scope.(type) {
		case DMLCrossTenant:
			return ClearReservation{}, false, nil
		case DMLSingleTenant, DMLGlobal:
			return NoReservationEffect{}, true, nil
		case nil:
			return nil, false, fmt.Errorf("unsupported DML job scope %T", sp.Scope)
		default:
			return nil, false, fmt.Errorf("unsupported DML job scope %T", sp.Scope)
		}
	case nil:
	}
	return nil, false, fmt.Errorf("unsupported job spec %T", spec)
}

func requireDDL(spec JobSpec) error {
	if _, ok := spec.(DDLJobSpec); !ok {
		return fmt.Errorf("command requires DDL job spec, got %T", spec)
	}
	return nil
}

func requireDML(spec JobSpec) (DMLJobSpec, error) {
	dml, ok := spec.(DMLJobSpec)
	if !ok {
		return DMLJobSpec{}, fmt.Errorf("command requires DML job spec, got %T", spec)
	}
	return dml, nil
}

func requireSingleTenantDML(spec JobSpec) (DMLJobSpec, DMLSingleTenant, error) {
	dml, err := requireDML(spec)
	if err != nil {
		return DMLJobSpec{}, DMLSingleTenant{}, err
	}
	sc, ok := dml.Scope.(DMLSingleTenant)
	if !ok {
		return DMLJobSpec{}, DMLSingleTenant{}, fmt.Errorf("command requires single-tenant DML scope, got %T", dml.Scope)
	}
	return dml, sc, nil
}

func requireGlobalDML(spec JobSpec) error {
	dml, err := requireDML(spec)
	if err != nil {
		return err
	}
	if _, ok := dml.Scope.(DMLGlobal); !ok {
		return fmt.Errorf("command requires global DML scope, got %T", dml.Scope)
	}
	return nil
}

func requireCrossTenantDML(spec JobSpec) error {
	dml, err := requireDML(spec)
	if err != nil {
		return err
	}
	if _, ok := dml.Scope.(DMLCrossTenant); !ok {
		return fmt.Errorf("command requires cross-tenant DML scope, got %T", dml.Scope)
	}
	return nil
}

func sanitizeFailure(reason reasons.Error, message string) JobFailure {
	if reason != (reasons.Error{}) && reason.Reason() == "" {
		reason = reasons.Error{}
	}
	msg := truncateUTF8(message, MaxFailureMessageBytes)
	if !utf8.ValidString(msg) {
		msg = truncateUTF8(strings.ToValidUTF8(msg, "\uFFFD"), MaxFailureMessageBytes)
	}
	if msg == "" {
		msg = defaultFailureMessage
	}
	return JobFailure{Reason: reason, Message: msg}
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}
