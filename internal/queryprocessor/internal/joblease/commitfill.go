package joblease

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

// EncodeJobRecordCommitFill encodes rec with commit-time placeholders according
// to fill and, when fill selects one or more timestamps, returns a fixed-width
// ValueTemplate covering every returned offset.
func EncodeJobRecordCommitFill(rec jobfmt.JobRecord, fill jobfmt.CommitTimeFill) ([]byte, opt.Val[commitrequest.ValueTemplate], error) {
	raw, offsets, err := jobfmt.EncodeJobRecordWithCommitTimeOffsets(rec, fill)
	if err != nil {
		return nil, opt.None[commitrequest.ValueTemplate](), err
	}
	if len(offsets) == 0 {
		return raw, opt.None[commitrequest.ValueTemplate](), nil
	}
	spans := make([]commitrequest.FillSpan, len(offsets))
	for i, off := range offsets {
		spans[i] = commitrequest.FillSpan{
			Offset: off,
			Len:    8,
			Value:  commitrequest.FillCommitTimeMicrosLE64,
		}
	}
	tmpl, err := commitrequest.NewValueTemplate(raw, spans...)
	if err != nil {
		return nil, opt.None[commitrequest.ValueTemplate](), fmt.Errorf("encode job record commit fill: %w", err)
	}
	return raw, opt.Some(tmpl), nil
}
