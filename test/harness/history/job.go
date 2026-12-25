package history

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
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
}

type jobRecordVisitor interface {
	startInvoke(JobStartInvokeRecord)
	startEnd(JobStartEndRecord)
	controlInvoke(JobControlInvokeRecord)
	controlEnd(JobControlEndRecord)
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
	CallID                int                `json:"call_id"`
	Worker                int                `json:"worker"`
	Life                  int                `json:"life"`
	Protocol              JobProtocol        `json:"protocol"`
	Tenant                opt.Val[TenantRef] `json:"tenant,omitzero"`
	TokenName             opt.Val[string]    `json:"token_name,omitzero"`
	JWT                   JWTCredential      `json:"jwt,omitzero"`
	FenceTokenRef         opt.Val[string]    `json:"fence_token_ref,omitzero"`
	SQL                   string             `json:"sql"`
	Params                []Value            `json:"params,omitempty"`
	IdempotencyKey        opt.Val[string]    `json:"idempotency_key,omitzero"`
	IdempotencyTTLSeconds opt.Val[int64]     `json:"idempotency_ttl_seconds,omitzero"`
	Tag                   opt.Val[string]    `json:"tag,omitzero"`
	DryRun                bool               `json:"dry_run,omitzero"`
	SentAt                opt.Val[time.Time] `json:"sent_at,omitzero"`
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
// against its reply (if present) and committed 0x06/0x05 WAL mutations.
type RecoveredJobStart struct {
	Invoke     JobStartInvokeRecord
	Outcome    JobCallOutcome
	JobID      opt.Val[ids.JobID]
	Source     JobRecoverySource
	CommitLSN  opt.Val[logentry.LSN]
	Candidates []ids.JobID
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

// RecoveredJobHistory holds the reconciled StartJob and ControlJob records.
type RecoveredJobHistory struct {
	Starts   []RecoveredJobStart
	Controls []RecoveredJobControl
}

// RecoverJobOptions customizes WAL matching during RecoverJobHistory.
type RecoverJobOptions struct {
	// DecodeIdemJobID optionally extracts the stored JobID from a committed
	// 0x05 idempotency record value.
	DecodeIdemJobID func(value []byte) (ids.JobID, bool)
	// MatchStatement optionally reports whether a pre-send wire SQL matches
	// the normalized statement stored in a 0x06 JobRecord. When nil, exact
	// string equality is used.
	MatchStatement func(wireSQL, storedStmt string) bool
}

type walJobHint struct {
	lsn   logentry.LSN
	jobID ids.JobID
	stmt  string
}

// RecoverJobHistory reconciles pre-send job history records against committed
// Meta WAL entries (0x06 job records and 0x05 idempotency records). An absent
// reply or OutcomeUnknown is never inferred as failure; committed 0x05/0x06
// mutations recover the missing job_id whenever uniquely attributable.
func RecoverJobHistory(recs []JobRecord, commits []Commit, opts RecoverJobOptions) (RecoveredJobHistory, error) {
	var startOrder []int
	starts := map[int]*JobStartInvokeRecord{}
	startEnds := map[int]JobStartEndRecord{}
	var controlOrder []int
	controls := map[int]*JobControlInvokeRecord{}
	controlEnds := map[int]JobControlEndRecord{}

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
		})
	}

	// Extract committed 0x06 initial job records (RUNNING) and 0x05
	// idempotency-key -> job_id mappings from commits.
	jobByID := map[ids.JobID]walJobHint{}
	var jobOrder []ids.JobID
	idemToJob := map[string]struct {
		jobID ids.JobID
		lsn   logentry.LSN
	}{}
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return RecoveredJobHistory{}, fmt.Errorf("decode commit LSN %d: %w", cm.LSN, err)
		}
		var entryJobs []ids.JobID
		for _, m := range e.Mutations {
			put, ok := m.(logentry.TablePut)
			if !ok {
				continue
			}
			switch {
			case len(put.Key) > 0 && put.Key[0] == keys.Job.Tag()[0]:
				jid, derr := keyspace.DecodeJobKey(put.Key)
				if derr != nil {
					continue
				}
				jrec, rerr := jobfmt.DecodeJobRecord(put.Value)
				if rerr != nil {
					continue
				}
				if _, seen := jobByID[jid]; !seen {
					jobByID[jid] = walJobHint{lsn: cm.LSN, jobID: jid, stmt: jrec.Statement}
					jobOrder = append(jobOrder, jid)
					entryJobs = append(entryJobs, jid)
				}
			case len(put.Key) > 0 && put.Key[0] == keys.IdempotencyKey.Tag()[0]:
				tn, rest, derr := keyspace.DecodeIdempotencyKeyPrefix(put.Key)
				if derr != nil || tn.HasTenant() || len(rest) == 0 {
					continue
				}
				if opts.DecodeIdemJobID != nil {
					if jid, ok := opts.DecodeIdemJobID(put.Value); ok && !jid.IsZero() {
						idemToJob[string(rest)] = struct {
							jobID ids.JobID
							lsn   logentry.LSN
						}{jobID: jid, lsn: cm.LSN}
					}
				}
			}
		}
		// If the entry carries one 0x06 put and one tenantless 0x05 put and no
		// custom decoder matched, link the idempotency key directly to that job.
		if len(entryJobs) == 1 {
			var idemKeys []string
			for _, m := range e.Mutations {
				put, ok := m.(logentry.TablePut)
				if !ok || len(put.Key) == 0 || put.Key[0] != keys.IdempotencyKey.Tag()[0] {
					continue
				}
				tn, rest, derr := keyspace.DecodeIdempotencyKeyPrefix(put.Key)
				if derr == nil && !tn.HasTenant() && len(rest) > 0 {
					idemKeys = append(idemKeys, string(rest))
				}
			}
			if len(idemKeys) == 1 {
				if _, exists := idemToJob[idemKeys[0]]; !exists {
					idemToJob[idemKeys[0]] = struct {
						jobID ids.JobID
						lsn   logentry.LSN
					}{jobID: entryJobs[0], lsn: cm.LSN}
				}
			}
		}
	}

	matchStmt := opts.MatchStatement
	if matchStmt == nil {
		matchStmt = func(wireSQL, storedStmt string) bool { return wireSQL == storedStmt }
	}

	claimed := map[ids.JobID]bool{}
	out := RecoveredJobHistory{
		Starts:   make([]RecoveredJobStart, 0, len(startOrder)),
		Controls: make([]RecoveredJobControl, 0, len(controlOrder)),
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

	// Second pass: recover missing reply job_ids from 0x05 idempotency commits.
	for i := range out.Starts {
		r := &out.Starts[i]
		if r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() || r.Invoke.DryRun {
			continue
		}
		key, hasKey := r.Invoke.IdempotencyKey.Get()
		if !hasKey {
			continue
		}
		if m, ok := idemToJob[key]; ok {
			r.JobID = opt.Some(m.jobID)
			r.Source = JobRecoveryIdempotencyWAL
			r.CommitLSN = opt.Some(m.lsn)
			r.Outcome = JobCallOutcomeOK
			claimed[m.jobID] = true
		}
	}

	// Third pass: recover unkeyed missing reply job_ids from uniquely matching
	// unclaimed 0x06 WAL records. Never infer failure when unmatched.
	for i := range out.Starts {
		r := &out.Starts[i]
		if r.Outcome != JobCallOutcomeUnknown || r.JobID.IsSome() || r.Invoke.DryRun {
			continue
		}
		if r.Invoke.IdempotencyKey.IsSome() {
			continue
		}
		var matches []walJobHint
		for _, jid := range jobOrder {
			if claimed[jid] {
				continue
			}
			h := jobByID[jid]
			if matchStmt(r.Invoke.SQL, h.stmt) {
				matches = append(matches, h)
			}
		}
		switch len(matches) {
		case 1:
			r.JobID = opt.Some(matches[0].jobID)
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
