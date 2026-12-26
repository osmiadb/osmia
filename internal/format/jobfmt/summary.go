package jobfmt

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// JobRecordSummary holds the envelope fields of a persisted 0x06, 0x28, or
// 0x2a JobRecord decoded without allocating Statement, Owner.Roles, or Failure
// strings.
type JobRecordSummary struct {
	ID         ids.JobID
	State      JobState
	Kind       JobKind
	FinishedAt opt.Val[ids.EpochMicros]
}

// DecodeJobRecordSummary parses only the envelope fields of data (job_id,
// statement, state, finished_at_micros, spec IDs, and presence of
// owner/failure/failed_tenant) while skipping the contents of the owner,
// failure, and failed_tenant messages. It reads the wire format as
// DecodeJobRecord does: a known field with another wire type is an unknown
// field and is skipped, the last occurrence of a scalar wins, and repeated
// submessages merge. A record rejected here is also rejected by
// DecodeJobRecord. A record accepted here can be rejected by DecodeJobRecord
// only for the contents of the owner, failure, or failed_tenant messages.
func DecodeJobRecordSummary(data []byte) (JobRecordSummary, error) {
	if len(data) > MaxRecordBytes {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %d bytes exceeds limit %d", len(data), MaxRecordBytes)
	}
	var (
		rawID           []byte
		stmtBytes       []byte
		rawState        internalv1.JobState
		hasFinished     bool
		finishedAt      ids.EpochMicros
		hasOwner        bool
		hasFailure      bool
		hasFailedTenant bool
		specKind        JobKind
		nsID            uint64
		tblID           uint64
		dmlBuf          []byte
	)
	err := rangeFields(data, func(num protowire.Number, typ protowire.Type, rest []byte) (int, error) {
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(rest)
			rawID = v
			return n, nil
		case num == 2 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(rest)
			// A string field must be UTF-8 at every occurrence, not only
			// at the last one.
			if n >= 0 && !utf8.Valid(v) {
				return 0, errors.New("statement is not valid UTF-8")
			}
			stmtBytes = v
			return n, nil
		case num == 3 && typ == protowire.VarintType:
			v, n := protowire.ConsumeVarint(rest)
			rawState = internalv1.JobState(v)
			return n, nil
		case num == 6 && typ == protowire.Fixed64Type:
			v, n := protowire.ConsumeFixed64(rest)
			hasFinished = true
			finishedAt = ids.EpochMicros(v)
			return n, nil
		case num == 8 && typ == protowire.BytesType:
			_, n := protowire.ConsumeBytes(rest)
			hasOwner = true
			return n, nil
		case num == 9 && typ == protowire.BytesType:
			_, n := protowire.ConsumeBytes(rest)
			hasFailure = true
			return n, nil
		case num == 10 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(rest)
			if n < 0 {
				return n, nil
			}
			if specKind != JobKindDDL {
				specKind = JobKindDDL
				dmlBuf = nil
			}
			return n, consumeDDLSpecSummary(v, &nsID, &tblID)
		case num == 12 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(rest)
			if n < 0 {
				return n, nil
			}
			if specKind != JobKindDML {
				specKind = JobKindDML
				nsID, tblID = 0, 0
				// Cap at len(v) so a subsequent append allocates instead of
				// mutating the caller's backing slice.
				dmlBuf = v[:len(v):len(v)]
			} else {
				dmlBuf = append(dmlBuf, v...)
			}
			return n, nil
		case num == 13 && typ == protowire.BytesType:
			_, n := protowire.ConsumeBytes(rest)
			hasFailedTenant = true
			return n, nil
		default:
			return protowire.ConsumeFieldValue(num, typ, rest), nil
		}
	})
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}

	id, err := ids.JobIDFromBytes(rawID)
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	state, err := jobStateFromProto(rawState)
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	var isCrossDML bool
	switch specKind {
	case JobKindDDL:
		if err := validateTextBytes("statement", stmtBytes, MaxStatementBytes); err != nil {
			return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
		}
		if nsID == 0 {
			return JobRecordSummary{}, errors.New("decode job record summary: DDL namespace ID is zero")
		}
		if tblID == 0 {
			return JobRecordSummary{}, errors.New("decode job record summary: DDL table ID is zero")
		}
	case JobKindDML:
		if len(stmtBytes) != 0 {
			return JobRecordSummary{}, errors.New("decode job record summary: DML job record must have empty statement")
		}
		var pbDML internalv1.DMLJobSpec
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(dmlBuf, &pbDML); err != nil {
			return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
		}
		sp, err := dmlSpecFromProto(&pbDML)
		if err != nil {
			return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
		}
		_, isCrossDML = sp.Scope.(DMLCrossTenant)
	default:
		return JobRecordSummary{}, errors.New("decode job record summary: job spec is missing")
	}
	if !hasOwner {
		return JobRecordSummary{}, errors.New("decode job record summary: job owner is missing")
	}
	if hasFailedTenant && (state != JobStateFailed || !isCrossDML) {
		return JobRecordSummary{}, errors.New("decode job record summary: failed_tenant is allowed only for FAILED cross-tenant DML jobs")
	}
	finOpt, err := validateJobState(state, specKind, hasFinished, finishedAt, hasFailure)
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	return JobRecordSummary{
		ID:         id,
		State:      state,
		Kind:       specKind,
		FinishedAt: finOpt,
	}, nil
}

// rangeFields calls field for each field of the encoded message data. field
// consumes the value at the start of rest and returns its length, or a
// negative protowire error code. Field numbers outside the valid range are
// rejected.
func rangeFields(data []byte, field func(num protowire.Number, typ protowire.Type, rest []byte) (int, error)) error {
	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return protowire.ParseError(n)
		}
		if num > protowire.MaxValidNumber {
			return fmt.Errorf("field number %d is out of range", num)
		}
		rest = rest[n:]
		m, err := field(num, typ, rest)
		if err != nil {
			return err
		}
		if m < 0 {
			return protowire.ParseError(m)
		}
		rest = rest[m:]
	}
	return nil
}

// consumeDDLSpecSummary merges one DDL spec message into nsID and tblID. A
// field that is present overwrites the earlier value, even with zero.
func consumeDDLSpecSummary(data []byte, nsID, tblID *uint64) error {
	return rangeFields(data, func(num protowire.Number, typ protowire.Type, rest []byte) (int, error) {
		switch {
		case num == 1 && typ == protowire.VarintType:
			v, n := protowire.ConsumeVarint(rest)
			*nsID = v
			return n, nil
		case num == 2 && typ == protowire.VarintType:
			v, n := protowire.ConsumeVarint(rest)
			*tblID = v
			return n, nil
		default:
			return protowire.ConsumeFieldValue(num, typ, rest), nil
		}
	})
}

func validateJobState(state JobState, kind JobKind, hasFinished bool, finishedAt ids.EpochMicros, hasFailure bool) (opt.Val[ids.EpochMicros], error) {
	switch state {
	case JobStateRunning:
		if hasFinished {
			return opt.None[ids.EpochMicros](), errors.New("state RUNNING must not set finished_at")
		}
		if hasFailure {
			return opt.None[ids.EpochMicros](), errors.New("state RUNNING must not set failure")
		}
		return opt.None[ids.EpochMicros](), nil
	case JobStatePaused:
		if hasFinished {
			return opt.None[ids.EpochMicros](), errors.New("state PAUSED must not set finished_at")
		}
		if hasFailure {
			return opt.None[ids.EpochMicros](), errors.New("state PAUSED must not set failure")
		}
		return opt.None[ids.EpochMicros](), nil
	case JobStateSucceeded:
		if !hasFinished {
			return opt.None[ids.EpochMicros](), errors.New("state SUCCEEDED requires finished_at")
		}
		if hasFailure {
			return opt.None[ids.EpochMicros](), errors.New("state SUCCEEDED must not set failure")
		}
		return opt.Some(finishedAt), nil
	case JobStateFailed:
		wantFinished := JobStateFailed.IsTerminal(kind)
		if hasFinished != wantFinished {
			return opt.None[ids.EpochMicros](), fmt.Errorf("state FAILED has finished_at=%t, want %t", hasFinished, wantFinished)
		}
		if !hasFailure {
			return opt.None[ids.EpochMicros](), errors.New("state FAILED requires failure")
		}
		if hasFinished {
			return opt.Some(finishedAt), nil
		}
		return opt.None[ids.EpochMicros](), nil
	case JobStateKilled:
		if !hasFinished {
			return opt.None[ids.EpochMicros](), errors.New("state KILLED requires finished_at")
		}
		if hasFailure {
			return opt.None[ids.EpochMicros](), errors.New("state KILLED must not set failure")
		}
		return opt.Some(finishedAt), nil
	default:
		return opt.None[ids.EpochMicros](), fmt.Errorf("invalid job state %d", state)
	}
}

func validateTextBytes(field string, b []byte, maxBytes int) error {
	if len(b) == 0 {
		return fmt.Errorf("%s is empty", field)
	}
	if len(b) > maxBytes {
		return fmt.Errorf("%s has %d bytes, exceeding limit %d", field, len(b), maxBytes)
	}
	if !utf8.Valid(b) {
		return fmt.Errorf("%s is not valid UTF-8", field)
	}
	return nil
}
