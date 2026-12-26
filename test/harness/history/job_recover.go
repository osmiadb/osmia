package history

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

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
	idemJobs := map[ids.JobID]bool{}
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
		idemJobs[hit.jobID] = true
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
		type entryIdemRef struct {
			ref     walIdemRef
			decoded bool
		}
		var entryHints []walJobHint
		entryNewJobs := map[ids.JobID]entryJobRef{}
		var entryIdems []entryIdemRef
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
				if derr != nil {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: decode idempotency_key (0x05) key %x: %w", cm.LSN, put.Key, derr)
				}
				if len(rest) == 0 {
					return RecoveredJobHistory{}, fmt.Errorf("commit LSN %d: idempotency_key (0x05) key %x has empty key text", cm.LSN, put.Key)
				}
				tid, hasTn := tn.ID()
				ref := walIdemRef{hasTenant: hasTn, tenantType: tn.TypeID(), tenantID: tid, key: string(rest)}
				decoded := false
				if opts.DecodeIdemJobID != nil {
					if jid, ok := opts.DecodeIdemJobID(put.Value); ok && !jid.IsZero() {
						addIdem(ref, walIdemHit{jobID: jid, lsn: cm.LSN})
						decoded = true
					}
				}
				entryIdems = append(entryIdems, entryIdemRef{ref: ref, decoded: decoded})
			}
		}
		for _, h := range entryHints {
			recordJob(h)
		}
		// Link one newly seen job record and one idempotency put in the same
		// tenant scope regardless of mutation order inside the entry. Link per
		// entry without skipping keys seen in earlier entries so a key reused
		// after TTL expiry produces multiple hits instead of attributing an
		// unanswered call to the earlier job.
		if len(entryNewJobs) == 1 && len(entryIdems) == 1 && !entryIdems[0].decoded {
			onlyID := slices.SortedFunc(maps.Keys(entryNewJobs), func(a, b ids.JobID) int { return a.Compare(b) })[0]
			ej := entryNewJobs[onlyID]
			ei := entryIdems[0].ref
			if ej.hasTenant == ei.hasTenant && ej.tenantType == ei.tenantType && ej.tenantID == ei.tenantID {
				addIdem(ei, walIdemHit{jobID: ej.jobID, lsn: cm.LSN})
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
			if claimed[jid] || idemJobs[jid] {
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
		var reg JobRegistrationScope
		switch r := sc.Registration.(type) {
		case jobfmt.DMLRegistrationUnbound:
			reg = JobRegistrationUnbound{}
		case jobfmt.DMLRegistrationBoundTenant:
			d, err := FenceTokenDigestFromSHA256(r.FenceTokenSHA256)
			if err != nil {
				return walJobHint{}, fmt.Errorf("invalid bound fence digest: %w", err)
			}
			reg = JobRegistrationBoundTenant{Digest: d}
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
		switch wr := ws.Registration.(type) {
		case JobRegistrationUnbound:
			if _, ok := gs.Registration.(JobRegistrationUnbound); !ok {
				return false
			}
		case JobRegistrationBoundTenant:
			gr, ok := gs.Registration.(JobRegistrationBoundTenant)
			if !ok || gr.Digest != wr.Digest {
				return false
			}
		default:
			return false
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
