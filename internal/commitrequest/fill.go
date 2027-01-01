package commitrequest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// FillValue identifies a commit-decided value encoded into a span of a
// ValueTemplate.
type FillValue uint8

const (
	// FillCommitTimeMicrosLE64 writes the commit wall-clock date in
	// microseconds since the Unix epoch as 8 little-endian bytes.
	FillCommitTimeMicrosLE64 FillValue = iota + 1
	// FillCommitTimeProtoInt64 writes the commit wall-clock date in
	// microseconds since the Unix epoch as a two's-complement Protobuf int64
	// varint (1 to binary.MaxVarintLen64 bytes).
	FillCommitTimeProtoInt64
	// FillCommitLSNBE64 writes the commit position's LSN as 8 big-endian bytes.
	FillCommitLSNBE64
)

func (v FillValue) spec() (minLen, maxLen int, usesCommitPos, ok bool) {
	switch v {
	case FillCommitTimeMicrosLE64:
		return 8, 8, false, true
	case FillCommitTimeProtoInt64:
		return 1, binary.MaxVarintLen64, false, true
	case FillCommitLSNBE64:
		return 8, 8, true, true
	default:
		return 0, 0, false, false
	}
}

// FillSpan names one placeholder byte range inside a ValueTemplate and the
// commit-decided value that replaces it during materialization.
//
//exhaustruct:enforce
type FillSpan struct {
	Offset int
	Len    int
	Value  FillValue
}

// ValueTemplate is an immutable byte template with one or more non-overlapping
// sorted placeholder spans filled at commit time. The zero value is invalid.
type ValueTemplate struct {
	raw           []byte
	spans         []FillSpan
	maxLen        int
	usesCommitPos bool
}

// CommitFill binds a destination KV key to a ValueTemplate materialized by the
// Adjudicator after Marks and without reading state.
//
//exhaustruct:enforce
type CommitFill struct {
	Key      []byte
	Template ValueTemplate
}

// NewValueTemplate validates raw and spans and returns an immutable
// ValueTemplate owning copies of both slices. Spans must be non-empty, sorted,
// non-overlapping, within raw, and sized for their FillValue.
func NewValueTemplate(raw []byte, spans ...FillSpan) (ValueTemplate, error) {
	if len(spans) == 0 {
		return ValueTemplate{}, errors.New("value template has no fill spans")
	}
	prevEnd := 0
	maxLen := len(raw)
	usesCommitPos := false
	for i, sp := range spans {
		minLen, maxWidth, spanUsesPos, ok := sp.Value.spec()
		if !ok {
			return ValueTemplate{}, fmt.Errorf("fill span %d has unknown value kind %d", i, sp.Value)
		}
		if sp.Len < minLen || sp.Len > maxWidth {
			return ValueTemplate{}, fmt.Errorf("fill span %d for value kind %d has length %d, outside %d to %d", i, sp.Value, sp.Len, minLen, maxWidth)
		}
		if sp.Offset < 0 || sp.Offset > len(raw) || sp.Len > len(raw)-sp.Offset {
			return ValueTemplate{}, fmt.Errorf("fill span %d at offset %d length %d exceeds template length %d", i, sp.Offset, sp.Len, len(raw))
		}
		if sp.Offset < prevEnd {
			return ValueTemplate{}, fmt.Errorf("fill span %d at offset %d overlaps or precedes prior span end %d", i, sp.Offset, prevEnd)
		}
		maxLen += maxWidth - sp.Len
		if spanUsesPos {
			usesCommitPos = true
		}
		prevEnd = sp.Offset + sp.Len
	}
	return ValueTemplate{
		raw:           bytes.Clone(raw),
		spans:         slices.Clone(spans),
		maxLen:        maxLen,
		usesCommitPos: usesCommitPos,
	}, nil
}

// Valid reports whether t was constructed by NewValueTemplate.
func (t ValueTemplate) Valid() bool {
	return len(t.spans) > 0
}

// Placeholder returns a copy of the template's raw placeholder bytes.
func (t ValueTemplate) Placeholder() []byte {
	return bytes.Clone(t.raw)
}

// PlaceholderLen returns the byte length of the raw placeholder.
func (t ValueTemplate) PlaceholderLen() int {
	return len(t.raw)
}

// MaxEncodedLen returns the upper bound on the byte length produced by
// Materialize.
func (t ValueTemplate) MaxEncodedLen() int {
	return t.maxLen
}

// UsesCommitPos reports whether any span in t encodes CommitPos.LSN.
func (t ValueTemplate) UsesCommitPos() bool {
	return t.usesCommitPos
}

// Materialize builds the final value for commit wall-clock date and commit
// position pos with a single output slice allocation.
func (t ValueTemplate) Materialize(date ids.EpochMicros, pos CommitPos) ([]byte, error) {
	if !t.Valid() {
		return nil, errors.New("value template is not initialized")
	}
	out := make([]byte, 0, t.maxLen)
	cursor := 0
	for i, sp := range t.spans {
		out = append(out, t.raw[cursor:sp.Offset]...)
		switch sp.Value {
		case FillCommitTimeMicrosLE64:
			out = binary.LittleEndian.AppendUint64(out, uint64(date))
		case FillCommitTimeProtoInt64:
			out = binary.AppendUvarint(out, uint64(date))
		case FillCommitLSNBE64:
			out = binary.BigEndian.AppendUint64(out, uint64(pos.LSN))
		default:
			return nil, fmt.Errorf("fill span %d has unknown value kind %d", i, sp.Value)
		}
		cursor = sp.Offset + sp.Len
	}
	return append(out, t.raw[cursor:]...), nil
}

// NameConflict selects how a named StreamEmit behaves when the tenant already
// holds a scheduled event with the same name. The zero value fails closed with
// NAMED_EVENT_EXISTS.
type NameConflict uint8

const (
	// NameConflictFail rejects the commit with NAMED_EVENT_EXISTS.
	NameConflictFail NameConflict = iota
	// NameConflictIgnore emits no event and records AssignedEmit{Ignored: true}.
	NameConflictIgnore
	// NameConflictInvariant rejects the commit with an internal error because
	// the transaction already verified the name free at its snapshot.
	NameConflictInvariant
)

// AssignedEmits carries the causal commit position and assigned event results
// passed to an EmitCompletion callback.
//
//exhaustruct:enforce
type AssignedEmits struct {
	CommitPos CommitPos
	Emits     []AssignedEmit
}

// EmitCompletion is a sealed commit-time hook that runs after StreamOps assign
// event results and before the Journal append. It cannot return arbitrary
// storage mutations. The zero value is invalid.
type EmitCompletion struct {
	kind emitCompletionKind
}

type emitCompletionKind interface {
	emitCompletion()
}

type emitCompletionResults struct {
	fn func(context.Context, AssignedEmits) error
}

func (emitCompletionResults) emitCompletion() {}

type emitCompletionRecord struct {
	record Mark
	fn     func(context.Context, AssignedEmits) ([]byte, error)
}

func (emitCompletionRecord) emitCompletion() {}

// CompleteEmitResults returns an EmitCompletion that calls fn with the commit
// position and assigned event results without writing a record mutation.
func CompleteEmitResults(fn func(context.Context, AssignedEmits) error) EmitCompletion {
	return EmitCompletion{kind: emitCompletionResults{fn: fn}}
}

// CompleteEmitRecord returns an EmitCompletion that calls fn to compute the
// suffix of record and writes record as a single TablePut.
func CompleteEmitRecord(record Mark, fn func(context.Context, AssignedEmits) ([]byte, error)) EmitCompletion {
	return EmitCompletion{kind: emitCompletionRecord{record: record, fn: fn}}
}

// EmitCompletionCases holds one handler for each EmitCompletion variant.
// exhaustruct rejects literals that omit a variant.
//
//exhaustruct:enforce
type EmitCompletionCases[R any] struct {
	Results func(fn func(context.Context, AssignedEmits) error) R
	Record  func(record Mark, fn func(context.Context, AssignedEmits) ([]byte, error)) R
}

// Match dispatches c to the handler for its variant and reports whether a
// variant matched. The zero value runs no handler and returns (zero, false).
func (c EmitCompletion) Match[R any](cases EmitCompletionCases[R]) (r R, ok bool) {
	switch v := c.kind.(type) {
	case emitCompletionResults:
		return cases.Results(v.fn), true
	case emitCompletionRecord:
		return cases.Record(v.record, v.fn), true
	default:
		var zero R
		return zero, false
	}
}

// Valid reports whether c holds a non-nil callback and, for CompleteEmitRecord,
// a record Mark with a non-empty Key and Value LeaderTime or MarkCommitPos.
func (c EmitCompletion) Valid() bool {
	switch v := c.kind.(type) {
	case emitCompletionResults:
		return v.fn != nil
	case emitCompletionRecord:
		return v.fn != nil && len(v.record.Key) > 0 &&
			(v.record.Value == LeaderTime || v.record.Value == MarkCommitPos)
	default:
		return false
	}
}
