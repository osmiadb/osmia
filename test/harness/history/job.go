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

// JobDMLScope is the sealed partition scope of a background DML job.
type JobDMLScope interface {
	jobDMLScope()
}

// JobDMLSingleTenant is a background DML job scoped to one tenant, optionally
// carrying its registration fence-binding state.
type JobDMLSingleTenant struct {
	Registration opt.Val[JobRegistrationScope]
}

func (JobDMLSingleTenant) jobDMLScope() {}

// JobDMLGlobal is a non-tenant background DML job running on the Global Shard.
type JobDMLGlobal struct{}

func (JobDMLGlobal) jobDMLScope() {}

// JobDMLCrossTenant is a Meta-owned background DML job spanning every tenant.
type JobDMLCrossTenant struct{}

func (JobDMLCrossTenant) jobDMLScope() {}

// JobDMLStatement is the sealed SQL statement shape of a background DML job.
type JobDMLStatement interface {
	jobDMLStatement()
}

// JobDMLUpdate is a background UPDATE job.
type JobDMLUpdate struct{}

func (JobDMLUpdate) jobDMLStatement() {}

// JobDMLDelete is a background DELETE job.
type JobDMLDelete struct{}

func (JobDMLDelete) jobDMLStatement() {}

// JobDMLInsertSelect is a background INSERT ... SELECT job with a non-empty
// source table name.
type JobDMLInsertSelect struct {
	SourceTable string
}

func (JobDMLInsertSelect) jobDMLStatement() {}

// JobDMLSpec records the sealed scope, statement shape, and target table of a
// background DML StartJob invocation.
type JobDMLSpec struct {
	Scope       JobDMLScope
	Statement   JobDMLStatement
	TargetTable string
}

// JobRegistrationScope is the sealed fence-binding state of a single-tenant
// DML job registration.
type JobRegistrationScope interface {
	jobRegistrationScope()
}

// JobRegistrationUnbound marks a single-tenant DML job not bound to any fence
// token digest.
type JobRegistrationUnbound struct{}

func (JobRegistrationUnbound) jobRegistrationScope() {}

// JobRegistrationBoundTenant marks a single-tenant DML job bound to a non-zero
// fence token digest.
type JobRegistrationBoundTenant struct {
	Digest FenceTokenDigest
}

func (JobRegistrationBoundTenant) jobRegistrationScope() {}

// FenceTokenDigest holds the non-zero SHA-256 digest of a tenant fence token.
// Raw fence token strings and bearer secrets are never stored.
type FenceTokenDigest struct {
	sum [sha256.Size]byte
}

// FenceTokenDigestFromSHA256 returns the FenceTokenDigest for sum, rejecting
// the all-zero digest.
func FenceTokenDigestFromSHA256(sum [sha256.Size]byte) (FenceTokenDigest, error) {
	if sum == ([sha256.Size]byte{}) {
		return FenceTokenDigest{}, errors.New("fence token digest is all zeros")
	}
	return FenceTokenDigest{sum: sum}, nil
}

// ParseFenceTokenDigest parses a 64-character lowercase hexadecimal non-zero
// SHA-256 digest.
func ParseFenceTokenDigest(s string) (FenceTokenDigest, error) {
	if len(s) != sha256.Size*2 {
		return FenceTokenDigest{}, fmt.Errorf("fence token digest has %d hex characters, want %d", len(s), sha256.Size*2)
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return FenceTokenDigest{}, errors.New("fence token digest must be lowercase hexadecimal")
		}
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return FenceTokenDigest{}, fmt.Errorf("decode fence token digest: %w", err)
	}
	return FenceTokenDigestFromSHA256([sha256.Size]byte(raw))
}

// SHA256 returns the 32-byte digest held by d.
func (d FenceTokenDigest) SHA256() [sha256.Size]byte { return d.sum }

// IsZero reports whether d is the uninitialized zero digest.
func (d FenceTokenDigest) IsZero() bool { return d.sum == ([sha256.Size]byte{}) }

// String returns the canonical lowercase hexadecimal form of d.
func (d FenceTokenDigest) String() string { return hex.EncodeToString(d.sum[:]) }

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
	CallID                int
	Worker                int
	Life                  int
	Protocol              JobProtocol
	Tenant                opt.Val[TenantRef]
	TokenName             opt.Val[string]
	JWT                   JWTCredential
	FenceTokenRef         opt.Val[string]
	DMLSpec               opt.Val[JobDMLSpec]
	SQL                   string
	Params                []Value
	IdempotencyKey        opt.Val[string]
	IdempotencyTTLSeconds opt.Val[int64]
	Tag                   opt.Val[string]
	DryRun                bool
	SentAt                opt.Val[time.Time]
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

const (
	jobWireScopeSingleTenant = "SINGLE_TENANT"
	jobWireScopeGlobal       = "GLOBAL"
	jobWireScopeCrossTenant  = "CROSS_TENANT"

	jobWireKindUpdate       = "UPDATE"
	jobWireKindDelete       = "DELETE"
	jobWireKindInsertSelect = "INSERT_SELECT"

	jobWireRegUnbound     = "UNBOUND"
	jobWireRegBoundTenant = "BOUND_TENANT"
)

type jobDMLSpecWire struct {
	Scope       string `json:"scope"`
	Kind        string `json:"kind"`
	TargetTable string `json:"target_table"`
	SourceTable string `json:"source_table,omitempty"`
}

type jobStartInvokeWire struct {
	jobHeaderWire
	CallID                int                `json:"call_id"`
	Worker                int                `json:"worker"`
	Life                  int                `json:"life"`
	Protocol              JobProtocol        `json:"protocol"`
	Tenant                opt.Val[TenantRef] `json:"tenant,omitzero"`
	TokenName             opt.Val[string]    `json:"token_name,omitzero"`
	JWT                   JWTCredential      `json:"jwt,omitzero"`
	FenceTokenRef         opt.Val[string]    `json:"fence_token_ref,omitzero"`
	DMLSpec               *jobDMLSpecWire    `json:"dml_spec,omitempty"`
	RegistrationScope     string             `json:"registration_scope,omitempty"`
	BoundFenceDigest      string             `json:"bound_fence_digest,omitempty"`
	SQL                   string             `json:"sql"`
	Params                []Value            `json:"params,omitempty"`
	IdempotencyKey        opt.Val[string]    `json:"idempotency_key,omitzero"`
	IdempotencyTTLSeconds opt.Val[int64]     `json:"idempotency_ttl_seconds,omitzero"`
	Tag                   opt.Val[string]    `json:"tag,omitzero"`
	DryRun                bool               `json:"dry_run,omitzero"`
	SentAt                opt.Val[time.Time] `json:"sent_at,omitzero"`
}

func encodeJobStartInvokeWire(seq, mark int, k JobStartInvokeRecord) (jobStartInvokeWire, error) {
	if err := validateJobStartInvoke(k); err != nil {
		return jobStartInvokeWire{}, err
	}
	w := jobStartInvokeWire{
		jobHeaderWire:         jobHeaderWire{Seq: seq, PrefixMark: mark, Kind: jobKindStartInvoke},
		CallID:                k.CallID,
		Worker:                k.Worker,
		Life:                  k.Life,
		Protocol:              k.Protocol,
		Tenant:                k.Tenant,
		TokenName:             k.TokenName,
		JWT:                   k.JWT,
		FenceTokenRef:         k.FenceTokenRef,
		SQL:                   k.SQL,
		Params:                k.Params,
		IdempotencyKey:        k.IdempotencyKey,
		IdempotencyTTLSeconds: k.IdempotencyTTLSeconds,
		Tag:                   k.Tag,
		DryRun:                k.DryRun,
		SentAt:                k.SentAt,
	}
	spec, hasSpec := k.DMLSpec.Get()
	if !hasSpec {
		return w, nil
	}
	dw := &jobDMLSpecWire{TargetTable: spec.TargetTable}
	switch sc := spec.Scope.(type) {
	case JobDMLSingleTenant:
		dw.Scope = jobWireScopeSingleTenant
		if reg, hasReg := sc.Registration.Get(); hasReg {
			switch r := reg.(type) {
			case JobRegistrationUnbound:
				w.RegistrationScope = jobWireRegUnbound
			case JobRegistrationBoundTenant:
				w.RegistrationScope = jobWireRegBoundTenant
				w.BoundFenceDigest = r.Digest.String()
			default:
				return jobStartInvokeWire{}, fmt.Errorf("job start invoke record has unknown registration scope %T", reg)
			}
		}
	case JobDMLGlobal:
		dw.Scope = jobWireScopeGlobal
	case JobDMLCrossTenant:
		dw.Scope = jobWireScopeCrossTenant
	default:
		return jobStartInvokeWire{}, fmt.Errorf("job start invoke record has unknown dml_spec scope %T", spec.Scope)
	}
	switch st := spec.Statement.(type) {
	case JobDMLUpdate:
		dw.Kind = jobWireKindUpdate
	case JobDMLDelete:
		dw.Kind = jobWireKindDelete
	case JobDMLInsertSelect:
		dw.Kind = jobWireKindInsertSelect
		dw.SourceTable = st.SourceTable
	default:
		return jobStartInvokeWire{}, fmt.Errorf("job start invoke record has unknown dml_spec statement %T", spec.Statement)
	}
	w.DMLSpec = dw
	return w, nil
}

func decodeJobStartInvokeWire(w jobStartInvokeWire) (JobStartInvokeRecord, error) {
	k := JobStartInvokeRecord{
		CallID:                w.CallID,
		Worker:                w.Worker,
		Life:                  w.Life,
		Protocol:              w.Protocol,
		Tenant:                w.Tenant,
		TokenName:             w.TokenName,
		JWT:                   w.JWT,
		FenceTokenRef:         w.FenceTokenRef,
		SQL:                   w.SQL,
		Params:                w.Params,
		IdempotencyKey:        w.IdempotencyKey,
		IdempotencyTTLSeconds: w.IdempotencyTTLSeconds,
		Tag:                   w.Tag,
		DryRun:                w.DryRun,
		SentAt:                w.SentAt,
	}
	if w.DMLSpec == nil {
		if w.RegistrationScope != "" || w.BoundFenceDigest != "" {
			return JobStartInvokeRecord{}, errors.New("job start invoke record sets registration_scope or bound_fence_digest without dml_spec")
		}
		if err := validateJobStartInvoke(k); err != nil {
			return JobStartInvokeRecord{}, err
		}
		return k, nil
	}
	var reg opt.Val[JobRegistrationScope]
	switch w.RegistrationScope {
	case "":
		if w.BoundFenceDigest != "" {
			return JobStartInvokeRecord{}, errors.New("job start invoke record sets bound_fence_digest without BOUND_TENANT registration_scope")
		}
	case jobWireRegUnbound:
		if w.BoundFenceDigest != "" {
			return JobStartInvokeRecord{}, errors.New("job start invoke record with UNBOUND registration_scope must not set bound_fence_digest")
		}
		reg = opt.Some[JobRegistrationScope](JobRegistrationUnbound{})
	case jobWireRegBoundTenant:
		if w.BoundFenceDigest == "" {
			return JobStartInvokeRecord{}, errors.New("job start invoke record with BOUND_TENANT registration_scope requires bound_fence_digest")
		}
		d, err := ParseFenceTokenDigest(w.BoundFenceDigest)
		if err != nil {
			return JobStartInvokeRecord{}, fmt.Errorf("job start invoke record: %w", err)
		}
		reg = opt.Some[JobRegistrationScope](JobRegistrationBoundTenant{Digest: d})
	default:
		return JobStartInvokeRecord{}, fmt.Errorf("job start invoke record has invalid registration_scope %q", w.RegistrationScope)
	}
	var scope JobDMLScope
	switch w.DMLSpec.Scope {
	case jobWireScopeSingleTenant:
		scope = JobDMLSingleTenant{Registration: reg}
	case jobWireScopeGlobal:
		if reg.IsSome() {
			return JobStartInvokeRecord{}, errors.New("job start invoke record allows registration_scope only for SINGLE_TENANT DML jobs")
		}
		scope = JobDMLGlobal{}
	case jobWireScopeCrossTenant:
		if reg.IsSome() {
			return JobStartInvokeRecord{}, errors.New("job start invoke record allows registration_scope only for SINGLE_TENANT DML jobs")
		}
		scope = JobDMLCrossTenant{}
	default:
		return JobStartInvokeRecord{}, fmt.Errorf("job start invoke record has invalid dml_spec scope %q", w.DMLSpec.Scope)
	}
	var stmt JobDMLStatement
	switch w.DMLSpec.Kind {
	case jobWireKindUpdate:
		if w.DMLSpec.SourceTable != "" {
			return JobStartInvokeRecord{}, errors.New("UPDATE DML job start invoke record must not set source_table")
		}
		stmt = JobDMLUpdate{}
	case jobWireKindDelete:
		if w.DMLSpec.SourceTable != "" {
			return JobStartInvokeRecord{}, errors.New("DELETE DML job start invoke record must not set source_table")
		}
		stmt = JobDMLDelete{}
	case jobWireKindInsertSelect:
		if w.DMLSpec.SourceTable == "" {
			return JobStartInvokeRecord{}, errors.New("INSERT_SELECT DML job start invoke record requires non-empty source_table")
		}
		stmt = JobDMLInsertSelect{SourceTable: w.DMLSpec.SourceTable}
	default:
		return JobStartInvokeRecord{}, fmt.Errorf("job start invoke record has invalid dml_spec kind %q", w.DMLSpec.Kind)
	}
	k.DMLSpec = opt.Some(JobDMLSpec{
		Scope:       scope,
		Statement:   stmt,
		TargetTable: w.DMLSpec.TargetTable,
	})
	if err := validateJobStartInvoke(k); err != nil {
		return JobStartInvokeRecord{}, err
	}
	return k, nil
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
				w, err := encodeJobStartInvokeWire(r.Seq, r.PrefixMark, k)
				if err != nil {
					return nil, err
				}
				return json.Marshal(w, json.Deterministic(true))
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
		k, err := decodeJobStartInvokeWire(w)
		if err != nil {
			return err
		}
		*r = JobRecord{Seq: w.Seq, PrefixMark: w.PrefixMark, Kind: k}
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
	return nil
}

func validateJobDMLSpec(spec JobDMLSpec, tenant opt.Val[TenantRef]) error {
	switch sc := spec.Scope.(type) {
	case JobDMLSingleTenant:
		if !tenant.IsSome() {
			return errors.New("SINGLE_TENANT DML job start invoke record requires tenant")
		}
		if reg, hasReg := sc.Registration.Get(); hasReg {
			switch r := reg.(type) {
			case JobRegistrationUnbound:
			case JobRegistrationBoundTenant:
				if r.Digest.IsZero() {
					return errors.New("job start invoke record: fence token digest is all zeros")
				}
			default:
				return fmt.Errorf("job start invoke record has invalid registration_scope %T", reg)
			}
		}
	case JobDMLGlobal:
		if tenant.IsSome() {
			return errors.New("GLOBAL DML job start invoke record must not set tenant")
		}
	case JobDMLCrossTenant:
		if tenant.IsSome() {
			return errors.New("CROSS_TENANT DML job start invoke record must not set tenant")
		}
	case nil:
		return errors.New("job start invoke record has nil dml_spec scope")
	default:
		return fmt.Errorf("job start invoke record has invalid dml_spec scope %T", spec.Scope)
	}
	if spec.TargetTable == "" {
		return errors.New("job start invoke record has empty dml_spec target_table")
	}
	switch st := spec.Statement.(type) {
	case JobDMLUpdate, JobDMLDelete:
	case JobDMLInsertSelect:
		if st.SourceTable == "" {
			return errors.New("INSERT_SELECT DML job start invoke record requires non-empty source_table")
		}
	case nil:
		return errors.New("job start invoke record has nil dml_spec statement")
	default:
		return fmt.Errorf("job start invoke record has invalid dml_spec statement %T", spec.Statement)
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
	lsn        logentry.LSN
	jobID      ids.JobID
	stmt       string
	rawSQL     string
	hasTenant  bool
	tenantType ids.TenantTypeID
	tenantID   string
	dmlScope   JobDMLScope
	dmlStmt    JobDMLStatement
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
			if existing.dmlScope == nil && h.dmlScope != nil {
				existing.dmlScope = h.dmlScope
				existing.dmlStmt = h.dmlStmt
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
		var entryHints []walJobHint
		entryNewJobs := map[ids.JobID]entryJobRef{}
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
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job (0x06) key %x: %w", cm.LSN, put.Key, derr)
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job (0x06) value for %s: %w", cm.LSN, jid, rerr)
				}
				h, herr := jobHintFromRecord(cm.LSN, jid, keyspace.NoTenant(), jrec)
				if herr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: job (0x06) %s: %w", cm.LSN, jid, herr)
				}
				entryHints = append(entryHints, h)
				if _, seenBefore := jobByID[jid]; !seenBefore {
					entryNewJobs[jid] = entryJobRef{jobID: jid}
				}
			case keys.TenantJob.Tag()[0]:
				tn, jid, derr := keyspace.DecodeTenantJobKey(put.Key)
				if derr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode tenant_job (0x28) key %x: %w", cm.LSN, put.Key, derr)
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode tenant_job (0x28) value for %s: %w", cm.LSN, jid, rerr)
				}
				tid, hasTn := tn.ID()
				h, herr := jobHintFromRecord(cm.LSN, jid, tn, jrec)
				if herr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: tenant_job (0x28) %s: %w", cm.LSN, jid, herr)
				}
				entryHints = append(entryHints, h)
				if _, seenBefore := jobByID[jid]; !seenBefore {
					entryNewJobs[jid] = entryJobRef{jobID: jid, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid}
				}
			case keys.ActiveDmlJob.Tag()[0]:
				tn, jid, derr := keyspace.DecodeActiveDmlJobKey(put.Key)
				if derr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode active_dml_job (0x2a) key %x: %w", cm.LSN, put.Key, derr)
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode active_dml_job (0x2a) value for %s: %w", cm.LSN, jid, rerr)
				}
				tid, hasTn := tn.ID()
				h, herr := jobHintFromRecord(cm.LSN, jid, tn, jrec)
				if herr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: active_dml_job (0x2a) %s: %w", cm.LSN, jid, herr)
				}
				entryHints = append(entryHints, h)
				if _, seenBefore := jobByID[jid]; !seenBefore {
					entryNewJobs[jid] = entryJobRef{jobID: jid, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid}
				}
			case keys.JobData.Tag()[0]:
				_, rest, perr := keyspace.DecodeJobDataPrefix(put.Key)
				if perr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b) key %x: %w", cm.LSN, put.Key, perr)
				}
				if len(rest) == 0 {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: job_data (0x2b) key %x missing subkey", cm.LSN, put.Key)
				}
				switch rest[0] {
				case 0x01:
					tn, jid, derr := keyspace.DecodeJobPayloadKey(put.Key)
					if derr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b/01) key %x: %w", cm.LSN, put.Key, derr)
					}
					ep, eerr := jobfmt.DecodeDMLExecPayload(put.Value)
					if eerr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b/01) value for %s: %w", cm.LSN, jid, eerr)
					}
					tid, hasTn := tn.ID()
					entryHints = append(entryHints, walJobHint{lsn: cm.LSN, jobID: jid, rawSQL: ep.RawSQL, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid})
				case 0x02:
					_, jid, derr := keyspace.DecodeJobRowCursorKey(put.Key)
					if derr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b/02) key %x: %w", cm.LSN, put.Key, derr)
					}
					if _, cerr := jobfmt.DecodeJobRowCursor(put.Value); cerr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b/02) value for %s: %w", cm.LSN, jid, cerr)
					}
				case 0x03:
					tn, jid, derr := keyspace.DecodeJobStatementKey(put.Key)
					if derr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b/03) key %x: %w", cm.LSN, put.Key, derr)
					}
					js, jerr := jobfmt.DecodeJobStatement(put.Value)
					if jerr != nil {
						return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode job_data (0x2b/03) value for %s: %w", cm.LSN, jid, jerr)
					}
					tid, hasTn := tn.ID()
					entryHints = append(entryHints, walJobHint{lsn: cm.LSN, jobID: jid, stmt: js.Statement, hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid})
				default:
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: job_data (0x2b) key %x has unknown subkey %#02x", cm.LSN, put.Key, rest[0])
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
		for _, h := range entryHints {
			recordJob(h)
		}
		// Link one newly seen job record and one idempotency put in the same
		// tenant scope regardless of mutation order inside the entry.
		if len(entryNewJobs) == 1 && len(entryIdems) == 1 {
			var ej entryJobRef
			for _, ref := range entryNewJobs {
				ej = ref
			}
			ei := entryIdems[0]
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

	// Third pass: recover unkeyed missing reply job_ids from unclaimed
	// 0x06/0x28/0x2a WAL records only when attribution is unique in both
	// directions (one matching call <-> one matching job).
	var eligible []int
	callMatches := map[int][]ids.JobID{}
	jobCallers := map[ids.JobID][]int{}
	for i := range out.Starts {
		r := &out.Starts[i]
		if r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() || r.Invoke.DryRun || r.Invoke.IdempotencyKey.IsSome() {
			continue
		}
		eligible = append(eligible, i)
		for _, jid := range jobOrder {
			if claimed[jid] {
				continue
			}
			h := jobByID[jid]
			if !jobHintMatchesInvoke(r.Invoke, *h, tenantMatches, matchStmt) {
				continue
			}
			callMatches[i] = append(callMatches[i], jid)
			jobCallers[jid] = append(jobCallers[jid], i)
		}
	}
	for _, i := range eligible {
		r := &out.Starts[i]
		matches := callMatches[i]
		if len(matches) == 1 && len(jobCallers[matches[0]]) == 1 {
			jid := matches[0]
			r.JobID = opt.Some(jid)
			r.CommittedJobID = opt.Some(jid)
			r.Source = JobRecoveryJobRecordWAL
			r.CommitLSN = opt.Some(jobByID[jid].lsn)
			r.Outcome = JobCallOutcomeOK
			claimed[jid] = true
			continue
		}
		r.Candidates = slices.Clone(matches)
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

func jobHintFromRecord(lsn logentry.LSN, jid ids.JobID, tn keyspace.Tenant, rec jobfmt.JobRecord) (walJobHint, error) {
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
		return h, nil
	}
	switch sc := dml.Scope.(type) {
	case jobfmt.DMLSingleTenant:
		var reg opt.Val[JobRegistrationScope]
		switch r := sc.Registration.(type) {
		case jobfmt.DMLRegistrationUnbound:
			reg = opt.Some[JobRegistrationScope](JobRegistrationUnbound{})
		case jobfmt.DMLRegistrationBoundTenant:
			d, err := FenceTokenDigestFromSHA256(r.FenceTokenSHA256)
			if err != nil {
				return walJobHint{}, fmt.Errorf("invalid bound fence digest: %w", err)
			}
			reg = opt.Some[JobRegistrationScope](JobRegistrationBoundTenant{Digest: d})
		default:
			return walJobHint{}, fmt.Errorf("unknown DML registration scope %T", sc.Registration)
		}
		h.dmlScope = JobDMLSingleTenant{Registration: reg}
	case jobfmt.DMLGlobal:
		h.dmlScope = JobDMLGlobal{}
	case jobfmt.DMLCrossTenant:
		h.dmlScope = JobDMLCrossTenant{}
	default:
		return walJobHint{}, fmt.Errorf("unknown DML scope %T", dml.Scope)
	}
	switch dml.Statement.(type) {
	case jobfmt.DMLUpdate:
		h.dmlStmt = JobDMLUpdate{}
	case jobfmt.DMLDelete:
		h.dmlStmt = JobDMLDelete{}
	case jobfmt.DMLInsertSelect:
		h.dmlStmt = JobDMLInsertSelect{}
	default:
		return walJobHint{}, fmt.Errorf("unknown DML statement %T", dml.Statement)
	}
	return h, nil
}

func sameDMLScopeAndStatement(want JobDMLSpec, gotScope JobDMLScope, gotStmt JobDMLStatement) bool {
	if gotScope == nil || gotStmt == nil {
		return false
	}
	switch ws := want.Scope.(type) {
	case JobDMLSingleTenant:
		gs, ok := gotScope.(JobDMLSingleTenant)
		if !ok {
			return false
		}
		if wreg, hasWReg := ws.Registration.Get(); hasWReg {
			greg, hasGReg := gs.Registration.Get()
			if !hasGReg {
				return false
			}
			switch wr := wreg.(type) {
			case JobRegistrationUnbound:
				if _, ok := greg.(JobRegistrationUnbound); !ok {
					return false
				}
			case JobRegistrationBoundTenant:
				gr, ok := greg.(JobRegistrationBoundTenant)
				if !ok || gr.Digest != wr.Digest {
					return false
				}
			default:
				return false
			}
		}
	case JobDMLGlobal:
		if _, ok := gotScope.(JobDMLGlobal); !ok {
			return false
		}
	case JobDMLCrossTenant:
		if _, ok := gotScope.(JobDMLCrossTenant); !ok {
			return false
		}
	default:
		return false
	}
	switch want.Statement.(type) {
	case JobDMLUpdate:
		_, ok := gotStmt.(JobDMLUpdate)
		return ok
	case JobDMLDelete:
		_, ok := gotStmt.(JobDMLDelete)
		return ok
	case JobDMLInsertSelect:
		_, ok := gotStmt.(JobDMLInsertSelect)
		return ok
	default:
		return false
	}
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
		if !sameDMLScopeAndStatement(spec, h.dmlScope, h.dmlStmt) {
			return false
		}
	}
	return (h.stmt != "" && matchStmt(inv.SQL, h.stmt)) || (h.rawSQL != "" && matchStmt(inv.SQL, h.rawSQL))
}
