package jobfmt

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	jobStartedAtField  protowire.Number = 5
	jobFinishedAtField protowire.Number = 6
	jobDMLSpecField    protowire.Number = 12
	dmlFrozenNowField  protowire.Number = 14
)

// EncodeJobRecordWithCommitTimeOffsets validates rec and fill, substitutes
// PlaceholderCommitTime into the fields named by fill, deterministically
// encodes the resulting JobRecord, and returns the encoded bytes alongside the
// strictly sorted byte offsets of every 8-byte fixed64 commit-time placeholder
// slot. NoCommitTimeFill returns EncodeJobRecord(rec), nil, nil.
func EncodeJobRecordWithCommitTimeOffsets(rec JobRecord, fill CommitTimeFill) ([]byte, []int, error) {
	if fill == nil {
		return nil, nil, errors.New("encode job record commit time offsets: fill descriptor is nil")
	}
	out := rec
	var (
		wantStarted  bool
		wantFrozen   bool
		wantFinished bool
	)
	switch f := fill.(type) {
	case NoCommitTimeFill:
		raw, err := EncodeJobRecord(rec)
		if err != nil {
			return nil, nil, fmt.Errorf("encode job record commit time offsets: %w", err)
		}
		return raw, nil, nil
	case FillStartedAt:
		out.StartedAt = PlaceholderCommitTime
		wantStarted = true
		if f.AlsoFrozenNow {
			dml, ok := out.Spec.(DMLJobSpec)
			if !ok {
				return nil, nil, errors.New("encode job record commit time offsets: AlsoFrozenNow requires DML job spec")
			}
			dml.FrozenNow = PlaceholderCommitTime
			out.Spec = dml
			wantFrozen = true
		}
	case FillFinishedAt:
		if out.Spec == nil {
			return nil, nil, errors.New("encode job record commit time offsets: spec is nil")
		}
		switch st := out.Status.(type) {
		case StatusSucceeded:
			st.FinishedAt = PlaceholderCommitTime
			out.Status = st
		case StatusFailed:
			if out.Spec.Kind() != JobKindDDL {
				return nil, nil, errors.New("encode job record commit time offsets: DML FAILED status has no finished_at")
			}
			if !st.FinishedAt.IsSome() {
				return nil, nil, errors.New("encode job record commit time offsets: DDL FAILED status is missing finished_at")
			}
			st.FinishedAt = opt.Some(PlaceholderCommitTime)
			out.Status = st
		case StatusKilled:
			st.FinishedAt = PlaceholderCommitTime
			out.Status = st
		case StatusRunning, StatusPaused:
			return nil, nil, fmt.Errorf("encode job record commit time offsets: state %s has no finished_at", out.State())
		case nil:
			return nil, nil, errors.New("encode job record commit time offsets: status is nil")
		default:
			return nil, nil, fmt.Errorf("encode job record commit time offsets: unsupported status %T", out.Status)
		}
		wantFinished = true
	default:
		return nil, nil, fmt.Errorf("encode job record commit time offsets: unsupported fill descriptor %T", fill)
	}

	raw, err := EncodeJobRecord(out)
	if err != nil {
		return nil, nil, fmt.Errorf("encode job record commit time offsets: %w", err)
	}
	if wantFinished {
		finishedOff, err := findFixed64FieldOffset(raw, jobFinishedAtField, "finished_at_micros")
		if err != nil {
			return nil, nil, fmt.Errorf("encode job record commit time offsets: %w", err)
		}
		return raw, []int{finishedOff}, nil
	}
	if !wantStarted {
		return nil, nil, errors.New("encode job record commit time offsets: no placeholder field selected")
	}
	if !wantFrozen {
		startedOff, err := findFixed64FieldOffset(raw, jobStartedAtField, "started_at_micros")
		if err != nil {
			return nil, nil, fmt.Errorf("encode job record commit time offsets: %w", err)
		}
		return raw, []int{startedOff}, nil
	}
	startedOff, frozenOff, err := findStartedAndFrozenOffsets(raw)
	if err != nil {
		return nil, nil, fmt.Errorf("encode job record commit time offsets: %w", err)
	}
	return raw, []int{startedOff, frozenOff}, nil
}

func findFixed64FieldOffset(data []byte, wantNum protowire.Number, name string) (int, error) {
	var (
		found  bool
		offset int
	)
	err := rangeFields(data, func(num protowire.Number, typ protowire.Type, rest []byte) (int, error) {
		if num != wantNum || typ != protowire.Fixed64Type {
			return protowire.ConsumeFieldValue(num, typ, rest), nil
		}
		v, n := protowire.ConsumeFixed64(rest)
		if n < 0 {
			return n, nil
		}
		if found {
			return 0, fmt.Errorf("duplicate %s field", name)
		}
		if n != 8 || v != uint64(PlaceholderCommitTime) {
			return 0, fmt.Errorf("%s placeholder value mismatch", name)
		}
		found = true
		offset = len(data) - len(rest)
		return n, nil
	})
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("missing %s field", name)
	}
	return offset, nil
}

func findStartedAndFrozenOffsets(data []byte) (startedOff, frozenOff int, err error) {
	var (
		startedFound bool
		dmlFound     bool
	)
	err = rangeFields(data, func(num protowire.Number, typ protowire.Type, rest []byte) (int, error) {
		switch {
		case num == jobStartedAtField && typ == protowire.Fixed64Type:
			v, n := protowire.ConsumeFixed64(rest)
			if n < 0 {
				return n, nil
			}
			if startedFound {
				return 0, errors.New("duplicate started_at_micros field")
			}
			if n != 8 || v != uint64(PlaceholderCommitTime) {
				return 0, errors.New("started_at_micros placeholder value mismatch")
			}
			startedFound = true
			startedOff = len(data) - len(rest)
			return n, nil
		case num == jobDMLSpecField && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(rest)
			if n < 0 {
				return n, nil
			}
			if dmlFound {
				return 0, errors.New("duplicate dml_spec field")
			}
			relOff, ferr := findFixed64FieldOffset(v, dmlFrozenNowField, "frozen_now_micros")
			if ferr != nil {
				return 0, ferr
			}
			subStart := (len(data) - len(rest)) + (n - len(v))
			dmlFound = true
			frozenOff = subStart + relOff
			return n, nil
		default:
			return protowire.ConsumeFieldValue(num, typ, rest), nil
		}
	})
	if err != nil {
		return 0, 0, err
	}
	if !startedFound {
		return 0, 0, errors.New("missing started_at_micros field")
	}
	if !dmlFound {
		return 0, 0, errors.New("missing dml_spec field")
	}
	if startedOff >= frozenOff {
		return 0, 0, fmt.Errorf("started_at_micros offset %d is not before frozen_now_micros offset %d", startedOff, frozenOff)
	}
	return startedOff, frozenOff, nil
}
