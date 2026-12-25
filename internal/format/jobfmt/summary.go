package jobfmt

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
)

// JobRecordSummary holds the envelope fields of a persisted 0x06 JobRecord
// decoded without allocating Statement, Owner.Roles, or Failure strings.
type JobRecordSummary struct {
	ID         ids.JobID
	State      JobState
	Kind       JobKind
	FinishedAt opt.Val[ids.EpochMicros]
}

// DecodeJobRecordSummary parses only the envelope fields of data (job_id,
// state, finished_at_micros, spec kind/IDs, and presence of owner/failure)
// while skipping Owner.Roles, Statement, and Failure string allocations.
// Envelope validation matches DecodeJobRecord so any record rejected here is
// also rejected by DecodeJobRecord.
func DecodeJobRecordSummary(data []byte) (JobRecordSummary, error) {
	if len(data) > MaxRecordBytes {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %d bytes exceeds limit %d", len(data), MaxRecordBytes)
	}
	var (
		rawID       []byte
		stmtBytes   []byte
		rawState    internalv1.JobState
		hasFinished bool
		finishedAt  ids.EpochMicros
		hasOwner    bool
		hasFailure  bool
		hasDDL      bool
		nsID        uint64
		tblID       uint64
	)
	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(n))
		}
		rest = rest[n:]
		switch int32(num) {
		case 1:
			if typ != protowire.BytesType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: job_id has wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			rawID = v
			rest = rest[m:]
		case 2:
			if typ != protowire.BytesType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: statement has wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			stmtBytes = v
			rest = rest[m:]
		case 3:
			if typ != protowire.VarintType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: state has wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			rawState = internalv1.JobState(v)
			rest = rest[m:]
		case 4, 7:
			if typ != protowire.VarintType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: field %d has wire type %d", num, typ)
			}
			_, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			rest = rest[m:]
		case 5:
			if typ != protowire.Fixed64Type {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: started_at_micros has wire type %d", typ)
			}
			_, m := protowire.ConsumeFixed64(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			rest = rest[m:]
		case 6:
			if typ != protowire.Fixed64Type {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: finished_at_micros has wire type %d", typ)
			}
			v, m := protowire.ConsumeFixed64(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			hasFinished = true
			finishedAt = ids.EpochMicros(v)
			rest = rest[m:]
		case 8:
			if typ != protowire.BytesType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: owner has wire type %d", typ)
			}
			_, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			hasOwner = true
			rest = rest[m:]
		case 9:
			if typ != protowire.BytesType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: failure has wire type %d", typ)
			}
			_, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			hasFailure = true
			rest = rest[m:]
		case 10:
			if typ != protowire.BytesType {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: ddl spec has wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			if err := consumeDDLSpecSummary(v, &nsID, &tblID); err != nil {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
			}
			hasDDL = true
			rest = rest[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", protowire.ParseError(m))
			}
			rest = rest[m:]
		}
	}

	id, err := ids.JobIDFromBytes(rawID)
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	if err := validateTextBytes("statement", stmtBytes, MaxStatementBytes); err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	state, err := jobStateFromProto(rawState)
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	if !hasDDL {
		return JobRecordSummary{}, errors.New("decode job record summary: job spec is missing")
	}
	if nsID == 0 {
		return JobRecordSummary{}, errors.New("decode job record summary: DDL namespace ID is zero")
	}
	if tblID == 0 {
		return JobRecordSummary{}, errors.New("decode job record summary: DDL table ID is zero")
	}
	if !hasOwner {
		return JobRecordSummary{}, errors.New("decode job record summary: job owner is missing")
	}
	finOpt, err := validateJobState(state, JobKindDDL, hasFinished, finishedAt, hasFailure)
	if err != nil {
		return JobRecordSummary{}, fmt.Errorf("decode job record summary: %w", err)
	}
	return JobRecordSummary{
		ID:         id,
		State:      state,
		Kind:       JobKindDDL,
		FinishedAt: finOpt,
	}, nil
}

func consumeDDLSpecSummary(data []byte, nsID, tblID *uint64) error {
	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return protowire.ParseError(n)
		}
		rest = rest[n:]
		switch int32(num) {
		case 1:
			if typ != protowire.VarintType {
				return fmt.Errorf("DDL namespace_id has wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if v != 0 {
				*nsID = v
			}
			rest = rest[m:]
		case 2:
			if typ != protowire.VarintType {
				return fmt.Errorf("DDL table_id has wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return protowire.ParseError(m)
			}
			if v != 0 {
				*tblID = v
			}
			rest = rest[m:]
		case 3:
			if typ != protowire.VarintType {
				return fmt.Errorf("DDL catalog_version has wire type %d", typ)
			}
			_, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return protowire.ParseError(m)
			}
			rest = rest[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return protowire.ParseError(m)
			}
			rest = rest[m:]
		}
	}
	return nil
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
