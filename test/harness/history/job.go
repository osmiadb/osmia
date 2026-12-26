package history

import (
	"bufio"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// JobProtocol identifies the client transport used by a StartJob or ControlJob
// RPC.
type JobProtocol string

const (
	JobProtocolGRPC     JobProtocol = EntryGRPC
	JobProtocolHTTPJSON JobProtocol = EntryHTTPJSON
)

// JobControlAction identifies the control operation of a ControlJob RPC.
type JobControlAction string

const (
	JobControlPause  JobControlAction = "PAUSE"
	JobControlResume JobControlAction = "RESUME"
	JobControlKill   JobControlAction = "KILL"
)

// JobDMLScopeKind identifies the partition scope of a background DML job.
type JobDMLScopeKind string

const (
	JobDMLScopeSingleTenant JobDMLScopeKind = "SINGLE_TENANT"
	JobDMLScopeGlobal       JobDMLScopeKind = "GLOBAL"
	JobDMLScopeCrossTenant  JobDMLScopeKind = "CROSS_TENANT"
)

// JobDMLKind identifies the SQL statement shape of a background DML job.
type JobDMLKind string

const (
	JobDMLUpdate       JobDMLKind = "UPDATE"
	JobDMLDelete       JobDMLKind = "DELETE"
	JobDMLInsertSelect JobDMLKind = "INSERT_SELECT"
)

// JobDMLSpec records the logical scope, statement kind, and target/source
// tables of a background DML StartJob invocation.
type JobDMLSpec struct {
	Scope       JobDMLScopeKind `json:"scope"`
	Kind        JobDMLKind      `json:"kind"`
	TargetTable string          `json:"target_table"`
	SourceTable opt.Val[string] `json:"source_table,omitzero"`
}

// JobRegistrationScope identifies whether a single-tenant DML job binds to a
// tenant fence token digest at registration time.
type JobRegistrationScope string

const (
	JobRegistrationUnbound     JobRegistrationScope = "UNBOUND"
	JobRegistrationBoundTenant JobRegistrationScope = "BOUND_TENANT"
)

// FenceTokenDigest is a lowercase hexadecimal SHA-256 digest of a tenant fence
// token. Raw fence token strings and bearer secrets are never stored.
type FenceTokenDigest string

// FenceTokenDigestFromSHA256 returns the canonical FenceTokenDigest for sum,
// rejecting the all-zero digest.
func FenceTokenDigestFromSHA256(sum [sha256.Size]byte) (FenceTokenDigest, error) {
	if sum == ([sha256.Size]byte{}) {
		return "", errors.New("fence token digest is all zeros")
	}
	return FenceTokenDigest(hex.EncodeToString(sum[:])), nil
}

// SHA256 validates d and decodes it to its 32-byte non-zero SHA-256 digest.
func (d FenceTokenDigest) SHA256() ([sha256.Size]byte, error) {
	if len(d) != sha256.Size*2 {
		return [sha256.Size]byte{}, fmt.Errorf("fence token digest has %d hex characters, want %d", len(d), sha256.Size*2)
	}
	for i := range len(d) {
		c := d[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return [sha256.Size]byte{}, errors.New("fence token digest must be lowercase hexadecimal")
		}
	}
	raw, err := hex.DecodeString(string(d))
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("decode fence token digest: %w", err)
	}
	sum := [sha256.Size]byte(raw)
	if sum == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, errors.New("fence token digest is all zeros")
	}
	return sum, nil
}

// JobStopCause identifies the event that stopped execution of a job at StopSeq.
type JobStopCause string

const (
	JobStopPause        JobStopCause = "PAUSE"
	JobStopKill         JobStopCause = "KILL"
	JobStopFailed       JobStopCause = "FAILED"
	JobStopDrop         JobStopCause = "DROP"
	JobStopFence        JobStopCause = "FENCE"
	JobStopUnfenceForce JobStopCause = "UNFENCE_FORCE"
)

// JobRecordKind is the sealed payload of one JobRecord JSONL line.
type JobRecordKind interface {
	acceptJob(jobRecordVisitor)
}

// JobRecordCases handles every JobRecordKind exhaustively.
//
//exhaustruct:enforce
type JobRecordCases[R any] struct {
	StartInvoke   func(JobStartInvokeRecord) R
	StartEnd      func(JobStartEndRecord) R
	ControlInvoke func(JobControlInvokeRecord) R
	ControlEnd    func(JobControlEndRecord) R
	StopEvent     func(JobStopEventRecord) R
}

type jobRecordVisitor interface {
	startInvoke(JobStartInvokeRecord)
	startEnd(JobStartEndRecord)
	controlInvoke(JobControlInvokeRecord)
	controlEnd(JobControlEndRecord)
	stopEvent(JobStopEventRecord)
}

type jobRecordMatcher[R any] struct {
	cases JobRecordCases[R]
	out   R
}

func (m *jobRecordMatcher[R]) startInvoke(r JobStartInvokeRecord) { m.out = m.cases.StartInvoke(r) }
func (m *jobRecordMatcher[R]) startEnd(r JobStartEndRecord)       { m.out = m.cases.StartEnd(r) }
func (m *jobRecordMatcher[R]) controlInvoke(r JobControlInvokeRecord) {
	m.out = m.cases.ControlInvoke(r)
}
func (m *jobRecordMatcher[R]) controlEnd(r JobControlEndRecord) { m.out = m.cases.ControlEnd(r) }
func (m *jobRecordMatcher[R]) stopEvent(r JobStopEventRecord)   { m.out = m.cases.StopEvent(r) }

// JobRecord is one durable JSONL record in a standalone crash-safe job wire
// history. PrefixMark increases monotonically so TruncateJobPrefix simulates
// mid-flight crashes cleanly.
type JobRecord struct {
	Seq        int
	PrefixMark int
	Kind       JobRecordKind
}

// Match dispatches r.Kind exhaustively through c.
func (r JobRecord) Match[R any](c JobRecordCases[R]) R {
	m := &jobRecordMatcher[R]{cases: c}
	r.Kind.acceptJob(m)
	return m.out
}

// JobStartInvokeRecord is recorded durably before sending a StartJob RPC. Raw
// bearer secrets and raw fence token strings are never stored.
type JobStartInvokeRecord struct {
	CallID                int                           `json:"call_id"`
	Worker                int                           `json:"worker"`
	Life                  int                           `json:"life"`
	Protocol              JobProtocol                   `json:"protocol"`
	Tenant                opt.Val[TenantRef]            `json:"tenant,omitzero"`
	TokenName             opt.Val[string]               `json:"token_name,omitzero"`
	JWT                   JWTCredential                 `json:"jwt,omitzero"`
	FenceTokenRef         opt.Val[string]               `json:"fence_token_ref,omitzero"`
	DMLSpec               opt.Val[JobDMLSpec]           `json:"dml_spec,omitzero"`
	RegistrationScope     opt.Val[JobRegistrationScope] `json:"registration_scope,omitzero"`
	BoundFenceDigest      opt.Val[FenceTokenDigest]     `json:"bound_fence_digest,omitzero"`
	SQL                   string                        `json:"sql"`
	Params                []Value                       `json:"params,omitempty"`
	IdempotencyKey        opt.Val[string]               `json:"idempotency_key,omitzero"`
	IdempotencyTTLSeconds opt.Val[int64]                `json:"idempotency_ttl_seconds,omitzero"`
	Tag                   opt.Val[string]               `json:"tag,omitzero"`
	DryRun                bool                          `json:"dry_run,omitzero"`
	SentAt                opt.Val[time.Time]            `json:"sent_at,omitzero"`
}

func (k JobStartInvokeRecord) acceptJob(v jobRecordVisitor) { v.startInvoke(k) }

// JobStartEndRecord records the wire reply or failure of a StartJob RPC.
type JobStartEndRecord struct {
	CallID   int                `json:"call_id"`
	Worker   int                `json:"worker"`
	Outcome  Outcome            `json:"outcome"`
	JobID    opt.Val[string]    `json:"job_id,omitzero"`
	Replayed bool               `json:"replayed,omitzero"`
	Code     opt.Val[string]    `json:"code,omitzero"`
	Reason   opt.Val[string]    `json:"reason,omitzero"`
	Metadata map[string]string  `json:"metadata,omitempty"`
	Error    opt.Val[string]    `json:"error,omitzero"`
	EndedAt  opt.Val[time.Time] `json:"ended_at,omitzero"`
}

func (k JobStartEndRecord) acceptJob(v jobRecordVisitor) { v.startEnd(k) }

// JobControlInvokeRecord is recorded durably before sending a ControlJob RPC.
// Raw bearer secrets and raw fence token strings are never stored.
type JobControlInvokeRecord struct {
	CallID        int                `json:"call_id"`
	Worker        int                `json:"worker"`
	Life          int                `json:"life"`
	Protocol      JobProtocol        `json:"protocol"`
	Action        JobControlAction   `json:"action"`
	TargetJobID   string             `json:"target_job_id"`
	Tenant        opt.Val[TenantRef] `json:"tenant,omitzero"`
	TokenName     opt.Val[string]    `json:"token_name,omitzero"`
	JWT           JWTCredential      `json:"jwt,omitzero"`
	FenceTokenRef opt.Val[string]    `json:"fence_token_ref,omitzero"`
	SQL           string             `json:"sql"`
	Params        []Value            `json:"params,omitempty"`
	Tag           opt.Val[string]    `json:"tag,omitzero"`
	SentAt        opt.Val[time.Time] `json:"sent_at,omitzero"`
}

func (k JobControlInvokeRecord) acceptJob(v jobRecordVisitor) { v.controlInvoke(k) }

// JobControlEndRecord records the wire reply or failure of a ControlJob RPC.
type JobControlEndRecord struct {
	CallID   int                `json:"call_id"`
	Worker   int                `json:"worker"`
	Outcome  Outcome            `json:"outcome"`
	State    opt.Val[string]    `json:"state,omitzero"`
	Changed  bool               `json:"changed,omitzero"`
	Code     opt.Val[string]    `json:"code,omitzero"`
	Reason   opt.Val[string]    `json:"reason,omitzero"`
	Metadata map[string]string  `json:"metadata,omitempty"`
	Error    opt.Val[string]    `json:"error,omitzero"`
	EndedAt  opt.Val[time.Time] `json:"ended_at,omitzero"`
}

func (k JobControlEndRecord) acceptJob(v jobRecordVisitor) { v.controlEnd(k) }

// JobStopEventRecord records a stop-barrier event observed for a job across
// PAUSE, KILL, FAILED, DROP, FENCE, or UNFENCE FORCE.
type JobStopEventRecord struct {
	TargetJobID string             `json:"target_job_id"`
	Cause       JobStopCause       `json:"cause"`
	StopSeq     uint64             `json:"stop_seq"`
	ShardID     opt.Val[string]    `json:"shard_id,omitzero"`
	CommitLSN   opt.Val[uint64]    `json:"commit_lsn,omitzero"`
	AckAt       opt.Val[time.Time] `json:"ack_at,omitzero"`
}

func (k JobStopEventRecord) acceptJob(v jobRecordVisitor) { v.stopEvent(k) }

// TruncateJobPrefix returns a copy of recs keeping only records whose
// PrefixMark is at most maxMark, simulating crash-boundary truncation.
func TruncateJobPrefix(recs []JobRecord, maxMark int) []JobRecord {
	n := 0
	for n < len(recs) && recs[n].PrefixMark <= maxMark {
		n++
	}
	return slices.Clone(recs[:n])
}

const (
	jobKindStartInvoke   = "job_start_invoke"
	jobKindStartEnd      = "job_start_end"
	jobKindControlInvoke = "job_control_invoke"
	jobKindControlEnd    = "job_control_end"
	jobKindStopEvent     = "job_stop_event"
)

type jobHeaderWire struct {
	Seq        int    `json:"seq"`
	PrefixMark int    `json:"prefix_mark"`
	Kind       string `json:"kind"`
}

type jobStartInvokeWire struct {
	jobHeaderWire
	JobStartInvokeRecord
}

type jobStartEndWire struct {
	jobHeaderWire
	JobStartEndRecord
}

type jobControlInvokeWire struct {
	jobHeaderWire
	JobControlInvokeRecord
}

type jobControlEndWire struct {
	jobHeaderWire
	JobControlEndRecord
}

type jobStopEventWire struct {
	jobHeaderWire
	JobStopEventRecord
}

// MarshalJSON encodes r as one tagged deterministic JSON object.
func (r JobRecord) MarshalJSON() ([]byte, error) {
	if r.Kind == nil {
		return nil, errors.New("job record has no kind")
	}
	return r.Match(JobRecordCases[func() ([]byte, error)]{
		StartInvoke: func(k JobStartInvokeRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateJobStartInvoke(k); err != nil {
					return nil, err
				}
				return json.Marshal(jobStartInvokeWire{
					jobHeaderWire:        jobHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: jobKindStartInvoke},
					JobStartInvokeRecord: k,
				}, json.Deterministic(true))
			}
		},
		StartEnd: func(k JobStartEndRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateJobCallID(k.CallID); err != nil {
					return nil, err
				}
				if !validOutcome(k.Outcome) {
					return nil, fmt.Errorf("job start end record has invalid outcome %q", k.Outcome)
				}
				return json.Marshal(jobStartEndWire{
					jobHeaderWire:     jobHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: jobKindStartEnd},
					JobStartEndRecord: k,
				}, json.Deterministic(true))
			}
		},
		ControlInvoke: func(k JobControlInvokeRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateJobControlInvoke(k); err != nil {
					return nil, err
				}
				return json.Marshal(jobControlInvokeWire{
					jobHeaderWire:          jobHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: jobKindControlInvoke},
					JobControlInvokeRecord: k,
				}, json.Deterministic(true))
			}
		},
		ControlEnd: func(k JobControlEndRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateJobCallID(k.CallID); err != nil {
					return nil, err
				}
				if !validOutcome(k.Outcome) {
					return nil, fmt.Errorf("job control end record has invalid outcome %q", k.Outcome)
				}
				return json.Marshal(jobControlEndWire{
					jobHeaderWire:       jobHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: jobKindControlEnd},
					JobControlEndRecord: k,
				}, json.Deterministic(true))
			}
		},
		StopEvent: func(k JobStopEventRecord) func() ([]byte, error) {
			return func() ([]byte, error) {
				if err := validateJobStopEvent(k); err != nil {
					return nil, err
				}
				return json.Marshal(jobStopEventWire{
					jobHeaderWire:      jobHeaderWire{Seq: r.Seq, PrefixMark: r.PrefixMark, Kind: jobKindStopEvent},
					JobStopEventRecord: k,
				}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a JobRecord written by MarshalJSON, rejecting unknown
// fields, invalid tags, and malformed payloads.
func (r *JobRecord) UnmarshalJSON(data []byte) error {
	var head struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return err
	}
	switch head.Kind {
	case jobKindStartInvoke:
		var w jobStartInvokeWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateJobStartInvoke(w.JobStartInvokeRecord); err != nil {
			return err
		}
		*r = JobRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.JobStartInvokeRecord}
		return nil
	case jobKindStartEnd:
		var w jobStartEndWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateJobCallID(w.CallID); err != nil {
			return err
		}
		if !validOutcome(w.Outcome) {
			return fmt.Errorf("job start end record has invalid outcome %q", w.Outcome)
		}
		*r = JobRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.JobStartEndRecord}
		return nil
	case jobKindControlInvoke:
		var w jobControlInvokeWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateJobControlInvoke(w.JobControlInvokeRecord); err != nil {
			return err
		}
		*r = JobRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.JobControlInvokeRecord}
		return nil
	case jobKindControlEnd:
		var w jobControlEndWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateJobCallID(w.CallID); err != nil {
			return err
		}
		if !validOutcome(w.Outcome) {
			return fmt.Errorf("job control end record has invalid outcome %q", w.Outcome)
		}
		*r = JobRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.JobControlEndRecord}
		return nil
	case jobKindStopEvent:
		var w jobStopEventWire
		if err := json.Unmarshal(data, &w, json.RejectUnknownMembers(true)); err != nil {
			return err
		}
		if err := validateJobStopEvent(w.JobStopEventRecord); err != nil {
			return err
		}
		*r = JobRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: w.JobStopEventRecord}
		return nil
	default:
		return fmt.Errorf("job record has unknown kind %q", head.Kind)
	}
}

func validateJobCallID(id int) error {
	if id <= 0 {
		return fmt.Errorf("job record call_id %d must be positive", id)
	}
	return nil
}

func validateJobProtocol(p JobProtocol) error {
	switch p {
	case JobProtocolGRPC, JobProtocolHTTPJSON:
		return nil
	default:
		return fmt.Errorf("job record has invalid protocol %q", p)
	}
}

func validateJobControlAction(a JobControlAction) error {
	switch a {
	case JobControlPause, JobControlResume, JobControlKill:
		return nil
	default:
		return fmt.Errorf("job control record has invalid action %q", a)
	}
}

func validateJobStartInvoke(k JobStartInvokeRecord) error {
	if err := validateJobCallID(k.CallID); err != nil {
		return err
	}
	if err := validateJobProtocol(k.Protocol); err != nil {
		return err
	}
	if k.SQL == "" {
		return errors.New("job start invoke record has empty sql")
	}
	if k.DryRun && (k.IdempotencyKey.IsSome() || k.IdempotencyTTLSeconds.IsSome()) {
		return errors.New("job start invoke record cannot combine dry_run with an idempotency key or ttl")
	}
	if ttl, hasTTL := k.IdempotencyTTLSeconds.Get(); hasTTL && ttl < 0 {
		return fmt.Errorf("job start invoke record has negative idempotency_ttl_seconds %d", ttl)
	}
	if spec, hasSpec := k.DMLSpec.Get(); hasSpec {
		if err := validateJobDMLSpec(spec, k.Tenant); err != nil {
			return err
		}
	}
	if reg, hasReg := k.RegistrationScope.Get(); hasReg {
		switch reg {
		case JobRegistrationUnbound:
			if k.BoundFenceDigest.IsSome() {
				return errors.New("job start invoke record with UNBOUND registration scope must not set bound_fence_digest")
			}
		case JobRegistrationBoundTenant:
			digest, hasDigest := k.BoundFenceDigest.Get()
			if !hasDigest {
				return errors.New("job start invoke record with BOUND_TENANT registration scope requires bound_fence_digest")
			}
			if _, err := digest.SHA256(); err != nil {
				return fmt.Errorf("job start invoke record: %w", err)
			}
			if spec, hasSpec := k.DMLSpec.Get(); hasSpec && spec.Scope != JobDMLScopeSingleTenant {
				return errors.New("job start invoke record allows BOUND_TENANT registration scope only for SINGLE_TENANT DML jobs")
			}
		default:
			return fmt.Errorf("job start invoke record has invalid registration_scope %q", reg)
		}
	} else if k.BoundFenceDigest.IsSome() {
		return errors.New("job start invoke record sets bound_fence_digest without BOUND_TENANT registration_scope")
	}
	return nil
}

func validateJobDMLSpec(spec JobDMLSpec, tenant opt.Val[TenantRef]) error {
	switch spec.Scope {
	case JobDMLScopeSingleTenant:
		if !tenant.IsSome() {
			return errors.New("SINGLE_TENANT DML job start invoke record requires tenant")
		}
	case JobDMLScopeGlobal, JobDMLScopeCrossTenant:
		if tenant.IsSome() {
			return fmt.Errorf("%s DML job start invoke record must not set tenant", spec.Scope)
		}
	default:
		return fmt.Errorf("job start invoke record has invalid dml_spec scope %q", spec.Scope)
	}
	if spec.TargetTable == "" {
		return errors.New("job start invoke record has empty dml_spec target_table")
	}
	switch spec.Kind {
	case JobDMLUpdate, JobDMLDelete:
		if spec.SourceTable.IsSome() {
			return fmt.Errorf("%s DML job start invoke record must not set source_table", spec.Kind)
		}
	case JobDMLInsertSelect:
		src, hasSrc := spec.SourceTable.Get()
		if !hasSrc || src == "" {
			return errors.New("INSERT_SELECT DML job start invoke record requires non-empty source_table")
		}
	default:
		return fmt.Errorf("job start invoke record has invalid dml_spec kind %q", spec.Kind)
	}
	return nil
}

func validateJobStopEvent(k JobStopEventRecord) error {
	if k.TargetJobID == "" {
		return errors.New("job stop event record has empty target_job_id")
	}
	switch k.Cause {
	case JobStopPause, JobStopKill, JobStopFailed, JobStopDrop, JobStopFence, JobStopUnfenceForce:
	default:
		return fmt.Errorf("job stop event record has invalid cause %q", k.Cause)
	}
	if lsn, hasLSN := k.CommitLSN.Get(); hasLSN && lsn == 0 {
		return errors.New("job stop event record has zero commit_lsn")
	}
	return nil
}

func validateJobControlInvoke(k JobControlInvokeRecord) error {
	if err := validateJobCallID(k.CallID); err != nil {
		return err
	}
	if err := validateJobProtocol(k.Protocol); err != nil {
		return err
	}
	if err := validateJobControlAction(k.Action); err != nil {
		return err
	}
	if k.TargetJobID == "" {
		return errors.New("job control invoke record has empty target_job_id")
	}
	if k.SQL == "" {
		return errors.New("job control invoke record has empty sql")
	}
	return nil
}

// WriteJobHistory writes recs to w as deterministic JSONL.
func WriteJobHistory(w io.Writer, recs []JobRecord) error {
	bw := bufio.NewWriter(w)
	for _, rec := range recs {
		b, err := json.Marshal(rec, json.Deterministic(true))
		if err != nil {
			return fmt.Errorf("encode job record %d: %w", rec.Seq, err)
		}
		if _, err := bw.Write(append(b, '\n')); err != nil {
			return fmt.Errorf("write job record %d: %w", rec.Seq, err)
		}
	}
	return bw.Flush()
}

// ReadJobHistory reads JSONL records written by WriteJobHistory.
func ReadJobHistory(r io.Reader) ([]JobRecord, error) {
	var out []JobRecord
	s := bufio.NewScanner(r)
	s.Buffer(nil, 64<<20)
	for n := 1; s.Scan(); n++ {
		var rec JobRecord
		if err := json.Unmarshal(s.Bytes(), &rec, json.RejectUnknownMembers(true)); err != nil {
			return nil, fmt.Errorf("line %d of the job history is not a job record: %w", n, err)
		}
		out = append(out, rec)
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("read job history: %w", err)
	}
	return out, nil
}

// JobCallOutcome reports the recovered outcome of a pre-send job RPC. Absent
// replies always map to JobCallOutcomeUnknown and are never inferred as failed.
type JobCallOutcome uint8

const (
	JobCallOutcomeUnknown JobCallOutcome = iota + 1
	JobCallOutcomeOK
	JobCallOutcomeFail
)

// JobRecoverySource reports how a missing StartJob reply job_id was recovered.
type JobRecoverySource uint8

const (
	JobRecoveryNone JobRecoverySource = iota
	JobRecoveryReply
	JobRecoveryIdempotencyWAL
	JobRecoveryJobRecordWAL
)

// RecoveredJobStart describes one pre-send StartJob invocation reconciled
// against its reply (if present) and committed 0x05/0x06/0x28/0x2a/0x2b WAL
// mutations. CommittedJobID holds the job ID corroborated by committed WAL,
// including when a crash truncates the StartJob response.
type RecoveredJobStart struct {
	Invoke         JobStartInvokeRecord
	Outcome        JobCallOutcome
	JobID          opt.Val[ids.JobID]
	CommittedJobID opt.Val[ids.JobID]
	Source         JobRecoverySource
	CommitLSN      opt.Val[logentry.LSN]
	Candidates     []ids.JobID
}

// RecoveredJobControl describes one pre-send ControlJob invocation reconciled
// against its reply (if present). TargetJobID is always retained from the
// pre-send record.
type RecoveredJobControl struct {
	Invoke  JobControlInvokeRecord
	Outcome JobCallOutcome
	State   opt.Val[string]
	Changed bool
}

// RecoveredJobHistory holds the reconciled StartJob, ControlJob, and stop-event
// records.
type RecoveredJobHistory struct {
	Starts     []RecoveredJobStart
	Controls   []RecoveredJobControl
	StopEvents []JobStopEventRecord
}

// RecoverJobOptions customizes WAL matching during RecoverJobHistory.
type RecoverJobOptions struct {
	// DecodeIdemJobID optionally extracts the stored JobID from a committed
	// 0x05 idempotency record value.
	DecodeIdemJobID func(value []byte) (ids.JobID, bool)
	// MatchStatement optionally reports whether a pre-send wire SQL matches
	// the normalized statement stored in a 0x06 JobRecord or 0x2b job_data
	// record. When nil, exact string equality is used.
	MatchStatement func(wireSQL, storedStmt string) bool
	// ResolveTenantType optionally maps a TenantRef.Type name to its numeric
	// tenant type ID when reconciling tenant-scoped 0x05/0x28/0x2a/0x2b commits.
	ResolveTenantType func(typeName string) (ids.TenantTypeID, bool)
}

type walJobHint struct {
	lsn         logentry.LSN
	jobID       ids.JobID
	stmt        string
	rawSQL      string
	hasTenant   bool
	tenantType  ids.TenantTypeID
	tenantID    string
	isDML       bool
	dmlScope    JobDMLScopeKind
	dmlKind     JobDMLKind
	boundDigest opt.Val[[sha256.Size]byte]
}

type walIdemRef struct {
	hasTenant  bool
	tenantType ids.TenantTypeID
	tenantID   string
	key        string
}

func compareWALIdemRef(a, b walIdemRef) int {
	switch {
	case a.hasTenant != b.hasTenant && !a.hasTenant:
		return -1
	case a.hasTenant != b.hasTenant:
		return 1
	}
	return cmp.Or(
		cmp.Compare(a.tenantType, b.tenantType),
		strings.Compare(a.tenantID, b.tenantID),
		strings.Compare(a.key, b.key),
	)
}

type walIdemHit struct {
	jobID ids.JobID
	lsn   logentry.LSN
}

// RecoverJobHistory reconciles pre-send job history records against committed
// WAL entries (0x06 job records, 0x28 tenant_job records, 0x2a active_dml_job
// records, 0x2b job_data statements/payloads, and 0x05 idempotency records).
// An absent reply or OutcomeUnknown is never inferred as failure; committed
// WAL mutations recover the missing job_id whenever uniquely attributable.
func RecoverJobHistory(recs []JobRecord, commits []Commit, opts RecoverJobOptions) (RecoveredJobHistory, error) {
	var startOrder []int
	starts := map[int]*JobStartInvokeRecord{}
	startEnds := map[int]JobStartEndRecord{}
	var controlOrder []int
	controls := map[int]*JobControlInvokeRecord{}
	controlEnds := map[int]JobControlEndRecord{}
	var stopEvents []JobStopEventRecord

	for _, rec := range recs {
		if rec.Kind == nil {
			return RecoveredJobHistory{}, fmt.Errorf("job record %d has nil kind", rec.Seq)
		}
		rec.Match(JobRecordCases[struct{}]{
			StartInvoke: func(k JobStartInvokeRecord) struct{} {
				if _, exists := starts[k.CallID]; !exists {
					startOrder = append(startOrder, k.CallID)
				}
				cp := k
				starts[k.CallID] = &cp
				return struct{}{}
			},
			StartEnd: func(k JobStartEndRecord) struct{} {
				startEnds[k.CallID] = k
				return struct{}{}
			},
			ControlInvoke: func(k JobControlInvokeRecord) struct{} {
				if _, exists := controls[k.CallID]; !exists {
					controlOrder = append(controlOrder, k.CallID)
				}
				cp := k
				controls[k.CallID] = &cp
				return struct{}{}
			},
			ControlEnd: func(k JobControlEndRecord) struct{} {
				controlEnds[k.CallID] = k
				return struct{}{}
			},
			StopEvent: func(k JobStopEventRecord) struct{} {
				stopEvents = append(stopEvents, k)
				return struct{}{}
			},
		})
	}

	jobByID := map[ids.JobID]*walJobHint{}
	var jobOrder []ids.JobID
	idemHits := map[walIdemRef][]walIdemHit{}
	recordJob := func(h walJobHint) {
		if existing, seen := jobByID[h.jobID]; seen {
			if existing.stmt == "" && h.stmt != "" {
				existing.stmt = h.stmt
			}
			if existing.rawSQL == "" && h.rawSQL != "" {
				existing.rawSQL = h.rawSQL
			}
			if !existing.isDML && h.isDML {
				existing.isDML = true
				existing.dmlScope = h.dmlScope
				existing.dmlKind = h.dmlKind
				existing.boundDigest = h.boundDigest
			}
			return
		}
		cp := h
		jobByID[h.jobID] = &cp
		jobOrder = append(jobOrder, h.jobID)
	}
	addIdem := func(ref walIdemRef, hit walIdemHit) {
		for _, prev := range idemHits[ref] {
			if prev.jobID == hit.jobID {
				return
			}
		}
		idemHits[ref] = append(idemHits[ref], hit)
	}
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return RecoveredJobHistory{}, fmt.Errorf("decode commit LSN %d: %w", cm.LSN, err)
		}
		type entryJobRef struct {
			jobID      ids.JobID
			hasTenant  bool
			tenantType ids.TenantTypeID
			tenantID   string
		}
		var entryJobs []entryJobRef
		var entryIdems []walIdemRef
		for _, m := range e.Mutations {
			put, ok := m.(logentry.TablePut)
			if !ok || len(put.Key) == 0 {
				continue
			}
			switch put.Key[0] {
			case keys.Job.Tag()[0]:
				jid, derr := keyspace.DecodeJobKey(put.Key)
				if derr != nil {
					continue
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					continue
				}
				h := jobHintFromRecord(cm.LSN, jid, keyspace.NoTenant(), jrec)
				_, seen := jobByID[jid]
				recordJob(h)
				if !seen {
					entryJobs = append(entryJobs, entryJobRef{jobID: jid})
				}
			case keys.TenantJob.Tag()[0]:
				tn, jid, derr := keyspace.DecodeTenantJobKey(put.Key)
				if derr != nil {
					continue
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					continue
				}
				tid, hasTn := tn.ID()
				h := jobHintFromRecord(cm.LSN, jid, tn, jrec)
				_, seen := jobByID[jid]
				recordJob(h)
				if !seen {
					entryJobs = append(entryJobs, entryJobRef{jobID: jid, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid})
				}
			case keys.ActiveDmlJob.Tag()[0]:
				tn, jid, derr := keyspace.DecodeActiveDmlJobKey(put.Key)
				if derr != nil {
					continue
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					continue
				}
				tid, hasTn := tn.ID()
				h := jobHintFromRecord(cm.LSN, jid, tn, jrec)
				_, seen := jobByID[jid]
				recordJob(h)
				if !seen {
					entryJobs = append(entryJobs, entryJobRef{jobID: jid, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid})
				}
			case keys.JobData.Tag()[0]:
				if tn, jid, derr := keyspace.DecodeJobStatementKey(put.Key); derr == nil {
					if js, jerr := jobfmt.DecodeJobStatement(put.Value); jerr == nil {
						tid, hasTn := tn.ID()
						recordJob(walJobHint{lsn: cm.LSN, jobID: jid, stmt: js.Statement, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid})
					}
					continue
				}
				if tn, jid, derr := keyspace.DecodeJobPayloadKey(put.Key); derr == nil {
					if ep, eerr := jobfmt.DecodeDMLExecPayload(put.Value); eerr == nil {
						tid, hasTn := tn.ID()
						recordJob(walJobHint{lsn: cm.LSN, jobID: jid, rawSQL: ep.RawSQL, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid})
					}
				}
			case keys.IdempotencyKey.Tag()[0]:
				tn, rest, derr := keyspace.DecodeIdempotencyKeyPrefix(put.Key)
				if derr != nil || len(rest) == 0 {
					continue
				}
				tid, hasTn := tn.ID()
				ref := walIdemRef{hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid, key: string(rest)}
				entryIdems = append(entryIdems, ref)
				if opts.DecodeIdemJobID != nil {
					if jid, ok := opts.DecodeIdemJobID(put.Value); ok && !jid.IsZero() {
						addIdem(ref, walIdemHit{jobID: jid, lsn: cm.LSN})
					}
				}
			}
		}
		// If the entry carries one newly seen job put and one idempotency put in
		// the same tenant scope and no custom decoder matched, link them directly.
		if len(entryJobs) == 1 && len(entryIdems) == 1 {
			ej, ei := entryJobs[0], entryIdems[0]
			if ej.hasTenant == ei.hasTenant && ej.tenantType == ei.tenantType && ej.tenantID == ei.tenantID {
				if _, exists := idemHits[ei]; !exists {
					addIdem(ei, walIdemHit{jobID: ej.jobID, lsn: cm.LSN})
				}
			}
		}
	}

	matchStmt := opts.MatchStatement
	if matchStmt == nil {
		matchStmt = func(wireSQL, storedStmt string) bool { return wireSQL == storedStmt }
	}
	tenantMatches := func(inv JobStartInvokeRecord, hasTn bool, ttype ids.TenantTypeID, tid string) bool {
		ref, wantTn := inv.Tenant.Get()
		if !wantTn {
			return !hasTn
		}
		if !hasTn || tid != ref.ID {
			return false
		}
		if opts.ResolveTenantType != nil {
			wantType, ok := opts.ResolveTenantType(ref.Type)
			return ok && ttype == wantType
		}
		return true
	}

	claimed := map[ids.JobID]bool{}
	out := RecoveredJobHistory{
		Starts:     make([]RecoveredJobStart, 0, len(startOrder)),
		Controls:   make([]RecoveredJobControl, 0, len(controlOrder)),
		StopEvents: stopEvents,
	}

	// First pass: resolve replied calls and claim their JobIDs.
	for _, callID := range startOrder {
		inv := *starts[callID]
		r := RecoveredJobStart{Invoke: inv, Outcome: JobCallOutcomeUnknown, Source: JobRecoveryNone}
		if end, ok := startEnds[callID]; ok {
			switch end.Outcome {
			case OK:
				r.Outcome = JobCallOutcomeOK
				if rawID, hasID := end.JobID.Get(); hasID && rawID != "" {
					jid, perr := ids.ParseJobID(rawID)
					if perr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("start call %d returned invalid job_id %q: %w", callID, rawID, perr)
					}
					r.JobID = opt.Some(jid)
					r.Source = JobRecoveryReply
					claimed[jid] = true
					if h, ok := jobByID[jid]; ok {
						r.CommittedJobID = opt.Some(jid)
						r.CommitLSN = opt.Some(h.lsn)
					}
				}
			case Fail:
				r.Outcome = JobCallOutcomeFail
			case Unknown:
				r.Outcome = JobCallOutcomeUnknown
			}
		}
		out.Starts = append(out.Starts, r)
	}

	// Second pass: recover missing reply job_ids from tenant-scoped 0x05 idempotency commits.
	for i := range out.Starts {
		r := &out.Starts[i]
		if r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() || r.Invoke.DryRun {
			continue
		}
		key, hasKey := r.Invoke.IdempotencyKey.Get()
		if !hasKey {
			continue
		}
		var hits []walIdemHit
		for _, ref := range slices.SortedFunc(maps.Keys(idemHits), compareWALIdemRef) {
			if ref.key != key || !tenantMatches(r.Invoke, ref.hasTenant, ref.tenantType, ref.tenantID) {
				continue
			}
			hits = append(hits, idemHits[ref]...)
		}
		if len(hits) == 1 {
			m := hits[0]
			r.JobID = opt.Some(m.jobID)
			r.CommittedJobID = opt.Some(m.jobID)
			r.Source = JobRecoveryIdempotencyWAL
			r.CommitLSN = opt.Some(m.lsn)
			r.Outcome = JobCallOutcomeOK
			claimed[m.jobID] = true
		} else if len(hits) > 1 {
			for _, m := range hits {
				r.Candidates = append(r.Candidates, m.jobID)
			}
		}
	}

	// Third pass: recover unkeyed missing reply job_ids from uniquely matching
	// unclaimed 0x06/0x28/0x2a WAL records. Never infer failure when unmatched.
	for i := range out.Starts {
		r := &out.Starts[i]
		if r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() || r.Invoke.DryRun {
			continue
		}
		if r.Invoke.IdempotencyKey.IsSome() {
			continue
		}
		var matches []*walJobHint
		for _, jid := range jobOrder {
			if claimed[jid] {
				continue
			}
			h := jobByID[jid]
			if !jobHintMatchesInvoke(r.Invoke, *h, tenantMatches, matchStmt) {
				continue
			}
			matches = append(matches, h)
		}
		switch len(matches) {
		case 1:
			r.JobID = opt.Some(matches[0].jobID)
			r.CommittedJobID = opt.Some(matches[0].jobID)
			r.Source = JobRecoveryJobRecordWAL
			r.CommitLSN = opt.Some(matches[0].lsn)
			r.Outcome = JobCallOutcomeOK
			claimed[matches[0].jobID] = true
		default:
			for _, m := range matches {
				r.Candidates = append(r.Candidates, m.jobID)
			}
		}
	}

	for _, callID := range controlOrder {
		inv := *controls[callID]
		r := RecoveredJobControl{Invoke: inv, Outcome: JobCallOutcomeUnknown}
		if end, ok := controlEnds[callID]; ok {
			switch end.Outcome {
			case OK:
				r.Outcome = JobCallOutcomeOK
				r.State = end.State
				r.Changed = end.Changed
			case Fail:
				r.Outcome = JobCallOutcomeFail
			case Unknown:
				r.Outcome = JobCallOutcomeUnknown
			}
		}
		out.Controls = append(out.Controls, r)
	}
	return out, nil
}

func jobHintFromRecord(lsn logentry.LSN, jid ids.JobID, tn keyspace.Tenant, rec jobfmt.JobRecord) walJobHint {
	tid, hasTn := tn.ID()
	h := walJobHint{
		lsn:        lsn,
		jobID:      jid,
		stmt:       rec.Statement,
		hasTenant:  hasTn,
		tenantType: tn.TypeID(),
		tenantID:   tid,
	}
	dml, ok := rec.Spec.(jobfmt.DMLJobSpec)
	if !ok {
		return h
	}
	h.isDML = true
	switch sc := dml.Scope.(type) {
	case jobfmt.DMLSingleTenant:
		h.dmlScope = JobDMLScopeSingleTenant
		if bound, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); isBound {
			h.boundDigest = opt.Some(bound.FenceTokenSHA256)
		}
	case jobfmt.DMLGlobal:
		h.dmlScope = JobDMLScopeGlobal
	case jobfmt.DMLCrossTenant:
		h.dmlScope = JobDMLScopeCrossTenant
	}
	switch dml.Statement.(type) {
	case jobfmt.DMLUpdate:
		h.dmlKind = JobDMLUpdate
	case jobfmt.DMLDelete:
		h.dmlKind = JobDMLDelete
	case jobfmt.DMLInsertSelect:
		h.dmlKind = JobDMLInsertSelect
	}
	return h
}

func jobHintMatchesInvoke(
	inv JobStartInvokeRecord,
	h walJobHint,
	tenantMatches func(JobStartInvokeRecord, bool, ids.TenantTypeID, string) bool,
	matchStmt func(wireSQL, storedStmt string) bool,
) bool {
	if !tenantMatches(inv, h.hasTenant, h.tenantType, h.tenantID) {
		return false
	}
	if spec, hasSpec := inv.DMLSpec.Get(); hasSpec {
		if !h.isDML || h.dmlScope != spec.Scope || h.dmlKind != spec.Kind {
			return false
		}
	}
	if reg, hasReg := inv.RegistrationScope.Get(); hasReg {
		switch reg {
		case JobRegistrationBoundTenant:
			digest, hasDigest := inv.BoundFenceDigest.Get()
			gotDigest, gotBound := h.boundDigest.Get()
			if !hasDigest || !gotBound {
				return false
			}
			wantSum, err := digest.SHA256()
			if err != nil || gotDigest != wantSum {
				return false
			}
		case JobRegistrationUnbound:
			if h.boundDigest.IsSome() {
				return false
			}
		}
	}
	return (h.stmt != "" && matchStmt(inv.SQL, h.stmt)) || (h.rawSQL != "" && matchStmt(inv.SQL, h.rawSQL))
}
