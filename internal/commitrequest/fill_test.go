package commitrequest_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestNewValueTemplateRejectionsAndZeroValue(t *testing.T) {
	raw16 := make([]byte, 16)
	cases := []struct {
		name  string
		raw   []byte
		spans []commitrequest.FillSpan
	}{
		{name: "no spans", raw: raw16},
		{name: "zero fill value", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 8, Value: 0}}},
		{name: "unknown fill value", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 8, Value: commitrequest.FillValue(99)}}},
		{name: "micros len 7", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 7, Value: commitrequest.FillCommitTimeMicrosLE64}}},
		{name: "micros len 9", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 9, Value: commitrequest.FillCommitTimeMicrosLE64}}},
		{name: "lsn len 7", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 7, Value: commitrequest.FillCommitLSNBE64}}},
		{name: "lsn len 9", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 9, Value: commitrequest.FillCommitLSNBE64}}},
		{name: "varint len 0", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: 0, Value: commitrequest.FillCommitTimeProtoInt64}}},
		{name: "varint len too big", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 0, Len: binary.MaxVarintLen64 + 1, Value: commitrequest.FillCommitTimeProtoInt64}}},
		{name: "negative offset", raw: raw16, spans: []commitrequest.FillSpan{{Offset: -1, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64}}},
		{name: "offset past end", raw: raw16, spans: []commitrequest.FillSpan{{Offset: 9, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64}}},
		{name: "offset overflow", raw: raw16, spans: []commitrequest.FillSpan{{Offset: math.MaxInt, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64}}},
		{name: "empty raw", raw: nil, spans: []commitrequest.FillSpan{{Offset: 0, Len: 1, Value: commitrequest.FillCommitTimeProtoInt64}}},
		{
			name: "overlapping spans",
			raw:  raw16,
			spans: []commitrequest.FillSpan{
				{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
				{Offset: 7, Len: 8, Value: commitrequest.FillCommitLSNBE64},
			},
		},
		{
			name: "unsorted spans",
			raw:  raw16,
			spans: []commitrequest.FillSpan{
				{Offset: 8, Len: 8, Value: commitrequest.FillCommitLSNBE64},
				{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := commitrequest.NewValueTemplate(tc.raw, tc.spans...); err == nil {
				t.Fatalf("NewValueTemplate succeeded for %s, want error", tc.name)
			}
		})
	}

	var zero commitrequest.ValueTemplate
	if zero.Valid() || zero.UsesCommitPos() || zero.PlaceholderLen() != 0 || zero.MaxEncodedLen() != 0 || zero.Placeholder() != nil {
		t.Fatalf("zero ValueTemplate unexpected accessors: valid=%v pos=%v len=%d max=%d raw=%v",
			zero.Valid(), zero.UsesCommitPos(), zero.PlaceholderLen(), zero.MaxEncodedLen(), zero.Placeholder())
	}
	if _, err := zero.Materialize(0, commitrequest.CommitPos{}); err == nil {
		t.Fatal("zero ValueTemplate.Materialize succeeded, want error")
	}
}

func TestValueTemplateImmutabilityAndMultiSpanMaterialize(t *testing.T) {
	raw := []byte("AA00000000BB11111111CC")
	spans := []commitrequest.FillSpan{
		{Offset: 2, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
		{Offset: 12, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
	}
	tmpl, err := commitrequest.NewValueTemplate(raw, spans...)
	if err != nil {
		t.Fatalf("NewValueTemplate: %v", err)
	}
	if !tmpl.Valid() || tmpl.UsesCommitPos() {
		t.Fatalf("unexpected template flags: valid=%v usesCommitPos=%v", tmpl.Valid(), tmpl.UsesCommitPos())
	}
	if tmpl.PlaceholderLen() != len(raw) || tmpl.MaxEncodedLen() != len(raw) {
		t.Fatalf("lengths = (%d, %d), want (%d, %d)", tmpl.PlaceholderLen(), tmpl.MaxEncodedLen(), len(raw), len(raw))
	}

	// Mutate caller inputs and returned Placeholder copy.
	origRaw := bytes.Clone(raw)
	raw[0] = 'X'
	spans[0].Value = commitrequest.FillCommitLSNBE64
	ph := tmpl.Placeholder()
	if !bytes.Equal(ph, origRaw) {
		t.Fatalf("Placeholder = %q, want %q", ph, origRaw)
	}
	ph[1] = 'Y'
	if !bytes.Equal(tmpl.Placeholder(), origRaw) {
		t.Fatalf("Placeholder after mutating copy = %q, want %q", tmpl.Placeholder(), origRaw)
	}
	if tmpl.UsesCommitPos() {
		t.Fatal("mutating caller spans flipped UsesCommitPos")
	}

	date := ids.EpochMicros(1767225600123456)
	got, err := tmpl.Materialize(date, commitrequest.CommitPos{LSN: 42})
	if err != nil {
		t.Fatalf("Materialize: %v", err)
	}
	var want []byte
	want = append(want, "AA"...)
	want = binary.LittleEndian.AppendUint64(want, uint64(date))
	want = append(want, "BB"...)
	want = binary.LittleEndian.AppendUint64(want, uint64(date))
	want = append(want, "CC"...)
	if !bytes.Equal(got, want) {
		t.Fatalf("Materialize = %x, want %x", got, want)
	}
}

func TestValueTemplateProtoInt64AndLSN(t *testing.T) {
	date2026 := ids.EpochMicros(time.Date(2026, 6, 15, 12, 30, 45, 123456000, time.UTC).UnixMicro())
	dates := []ids.EpochMicros{
		-86_400_000_000,
		0,
		100,
		date2026,
		math.MaxInt64,
	}
	// Adjacent placeholder of 1 byte followed by 8-byte LSN span.
	raw := []byte("P\x00LLLLLLLLS")
	tmpl, err := commitrequest.NewValueTemplate(
		raw,
		commitrequest.FillSpan{Offset: 1, Len: 1, Value: commitrequest.FillCommitTimeProtoInt64},
		commitrequest.FillSpan{Offset: 2, Len: 8, Value: commitrequest.FillCommitLSNBE64},
	)
	if err != nil {
		t.Fatalf("NewValueTemplate: %v", err)
	}
	if !tmpl.UsesCommitPos() {
		t.Fatal("UsesCommitPos = false, want true for FillCommitLSNBE64")
	}
	wantMax := len(raw) + (binary.MaxVarintLen64 - 1)
	if tmpl.MaxEncodedLen() != wantMax {
		t.Fatalf("MaxEncodedLen = %d, want %d", tmpl.MaxEncodedLen(), wantMax)
	}
	pos := commitrequest.CommitPos{LSN: logentry.LSN(0x0102030405060708)}
	for _, date := range dates {
		got, err := tmpl.Materialize(date, pos)
		if err != nil {
			t.Fatalf("Materialize(%d): %v", date, err)
		}
		var want []byte
		want = append(want, 'P')
		want = protowire.AppendVarint(want, uint64(date))
		want = binary.BigEndian.AppendUint64(want, uint64(pos.LSN))
		want = append(want, 'S')
		if !bytes.Equal(got, want) {
			t.Fatalf("Materialize(%d) = %x, want %x", date, got, want)
		}
		if len(got) > tmpl.MaxEncodedLen() {
			t.Fatalf("Materialize(%d) len %d exceeds MaxEncodedLen %d", date, len(got), tmpl.MaxEncodedLen())
		}
	}

	// Single output slice allocation check.
	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := tmpl.Materialize(date2026, pos); err != nil {
			t.Fatal(err)
		}
	}); allocs != 1 {
		t.Fatalf("Materialize allocated %v times, want 1", allocs)
	}
}

func TestValueTemplateProtoInt64OnlyDoesNotUseCommitPos(t *testing.T) {
	tmpl, err := commitrequest.NewValueTemplate(
		make([]byte, 3),
		commitrequest.FillSpan{Offset: 0, Len: 3, Value: commitrequest.FillCommitTimeProtoInt64},
	)
	if err != nil {
		t.Fatalf("NewValueTemplate: %v", err)
	}
	if tmpl.UsesCommitPos() {
		t.Fatal("UsesCommitPos = true for FillCommitTimeProtoInt64-only template, want false")
	}
	req := commitrequest.Request{
		CommitFills: []commitrequest.CommitFill{{Key: []byte("k"), Template: tmpl}},
	}
	if req.NoWrite() {
		t.Fatal("Request with CommitFills reported NoWrite() == true")
	}
}

func TestEmitCompletionValidationAndMatch(t *testing.T) {
	resultsFn := func(context.Context, commitrequest.AssignedEmits) error { return nil }
	recordFn := func(context.Context, commitrequest.AssignedEmits) ([]byte, error) { return []byte("s"), nil }
	ltMark := commitrequest.Mark{Key: []byte("rec"), Value: commitrequest.LeaderTime}
	posMark := commitrequest.Mark{Key: []byte("rec"), Value: commitrequest.MarkCommitPos}

	// Zero value: invalid, Match runs no case and returns ok == false.
	var zero commitrequest.EmitCompletion
	if zero.Valid() {
		t.Fatal("zero EmitCompletion reported Valid() == true")
	}
	calls := 0
	got, ok := zero.Match(commitrequest.EmitCompletionCases[string]{
		Results: func(func(context.Context, commitrequest.AssignedEmits) error) string {
			calls++
			return "results"
		},
		Record: func(commitrequest.Mark, func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) string {
			calls++
			return "record"
		},
	})
	if ok || got != "" || calls != 0 {
		t.Fatalf("zero Match = (%q, %v) calls=%d, want (\"\", false) calls=0", got, ok, calls)
	}

	// Results variant.
	resEC := commitrequest.CompleteEmitResults(resultsFn)
	if !resEC.Valid() {
		t.Fatal("valid CompleteEmitResults reported Valid() == false")
	}
	resCalls, recCalls := 0, 0
	got, ok = resEC.Match(commitrequest.EmitCompletionCases[string]{
		Results: func(fn func(context.Context, commitrequest.AssignedEmits) error) string {
			resCalls++
			if fn == nil {
				t.Fatal("Results callback was nil")
			}
			return "results"
		},
		Record: func(commitrequest.Mark, func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) string {
			recCalls++
			return "record"
		},
	})
	if !ok || got != "results" || resCalls != 1 || recCalls != 0 {
		t.Fatalf("Results Match = (%q, %v) calls=(%d,%d)", got, ok, resCalls, recCalls)
	}

	// Record variant.
	recEC := commitrequest.CompleteEmitRecord(posMark, recordFn)
	if !recEC.Valid() {
		t.Fatal("valid CompleteEmitRecord reported Valid() == false")
	}
	resCalls, recCalls = 0, 0
	got, ok = recEC.Match(commitrequest.EmitCompletionCases[string]{
		Results: func(func(context.Context, commitrequest.AssignedEmits) error) string {
			resCalls++
			return "results"
		},
		Record: func(m commitrequest.Mark, fn func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) string {
			recCalls++
			if !bytes.Equal(m.Key, posMark.Key) || m.Value != commitrequest.MarkCommitPos || fn == nil {
				t.Fatalf("unexpected Record args: %+v %v", m, fn != nil)
			}
			return "record"
		},
	})
	if !ok || got != "record" || resCalls != 0 || recCalls != 1 {
		t.Fatalf("Record Match = (%q, %v) calls=(%d,%d)", got, ok, resCalls, recCalls)
	}

	// Validity table.
	validCases := []struct {
		name string
		ec   commitrequest.EmitCompletion
		want bool
	}{
		{name: "results nil fn", ec: commitrequest.CompleteEmitResults(nil), want: false},
		{name: "record leader time", ec: commitrequest.CompleteEmitRecord(ltMark, recordFn), want: true},
		{name: "record commit pos", ec: commitrequest.CompleteEmitRecord(posMark, recordFn), want: true},
		{name: "record nil fn", ec: commitrequest.CompleteEmitRecord(ltMark, nil), want: false},
		{name: "record empty key", ec: commitrequest.CompleteEmitRecord(commitrequest.Mark{Value: commitrequest.LeaderTime}, recordFn), want: false},
		{name: "record counter mark", ec: commitrequest.CompleteEmitRecord(commitrequest.Mark{Key: []byte("rec"), Value: commitrequest.Counter}, recordFn), want: false},
		{name: "record object id mark", ec: commitrequest.CompleteEmitRecord(commitrequest.Mark{Key: []byte("rec"), Value: commitrequest.HighestObjectID}, recordFn), want: false},
	}
	for _, tc := range validCases {
		if got := tc.ec.Valid(); got != tc.want {
			t.Errorf("%s: Valid() = %v, want %v", tc.name, got, tc.want)
		}
	}
}
