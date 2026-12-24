package ids_test

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestParseTagAndOptionalTag(t *testing.T) {
	valid := []string{
		"a",
		"checkout.create_order",
		"svc-1.op_2.v3",
		strings.Repeat("a", ids.TagMaxBytes),
		strings.TrimSuffix(strings.Repeat("a.", ids.TagMaxSegments), "."),
	}
	for _, s := range valid {
		got, err := ids.ParseTag(s)
		if err != nil {
			t.Fatalf("ParseTag(%q): unexpected error: %v", s, err)
		}
		var _ dberr.Named = got
		if got.String() != s || got.IdentName() != s {
			t.Errorf("Tag(%q) = (%q, %q)", s, got.String(), got.IdentName())
		}
		optGot, err := ids.ParseOptionalTag(s)
		if err != nil {
			t.Fatalf("ParseOptionalTag(%q): unexpected error: %v", s, err)
		}
		v, ok := optGot.Get()
		if !ok || v != got {
			t.Errorf("ParseOptionalTag(%q) = (%v, %t), want (%v, true)", s, v, ok, got)
		}
	}

	emptyOpt, err := ids.ParseOptionalTag("")
	if err != nil || emptyOpt.IsSome() {
		t.Fatalf("ParseOptionalTag(\"\") = (%v, %v), want (None, nil)", emptyOpt, err)
	}

	invalid := []struct {
		raw  string
		kind ids.TagErrorKind
		pos  opt.Val[int]
		size int
	}{
		{"", ids.TagErrEmpty, opt.None[int](), 0},
		{".", ids.TagErrEmptySegment, opt.Some(0), 1},
		{".a", ids.TagErrEmptySegment, opt.Some(0), 2},
		{"a.", ids.TagErrEmptySegment, opt.Some(1), 2},
		{"a..b", ids.TagErrEmptySegment, opt.Some(2), 4},
		{"A", ids.TagErrUppercase, opt.Some(0), 1},
		{"checkout.CreateOrder", ids.TagErrUppercase, opt.Some(9), 20},
		{"a b", ids.TagErrInvalidByte, opt.Some(1), 3},
		{"a/b", ids.TagErrInvalidByte, opt.Some(1), 3},
		{"a:b", ids.TagErrInvalidByte, opt.Some(1), 3},
		{"あ", ids.TagErrInvalidByte, opt.Some(0), len("あ")},
		{strings.Repeat("a", ids.TagMaxBytes+1), ids.TagErrTooLong, opt.None[int](), ids.TagMaxBytes + 1},
		{strings.TrimSuffix(strings.Repeat("a.", ids.TagMaxSegments+1), "."), ids.TagErrTooManySegments, opt.Some(2*ids.TagMaxSegments - 1), 2*ids.TagMaxSegments + 1},
	}
	for _, tc := range invalid {
		if got, err := ids.ParseTag(tc.raw); err == nil {
			t.Errorf("ParseTag(%q) succeeded with %q, want error", tc.raw, got)
		} else if te, ok := errors.AsType[*ids.TagError](err); !ok || te.Kind != tc.kind || te.Pos != tc.pos || te.Size != tc.size {
			t.Errorf("ParseTag(%q) err = %#v, want TagError{Kind:%d Pos:%v Size:%d}", tc.raw, err, tc.kind, tc.pos, tc.size)
		}
		if tc.raw != "" {
			if got, err := ids.ParseOptionalTag(tc.raw); err == nil {
				t.Errorf("ParseOptionalTag(%q) succeeded with %v, want error", tc.raw, got)
			}
		}
	}
}

func TestQueryIDFingerprintAndStatsPeriodStart(t *testing.T) {
	id, err := ids.NewQueryID(rand.Reader)
	if err != nil {
		t.Fatalf("NewQueryID: %v", err)
	}
	var _ dberr.Named = id
	if got := id.IdentName(); got != id.String() || got != strings.ToLower(got) {
		t.Fatalf("QueryID string/ident = %q / %q", id.String(), got)
	}
	if _, err := ids.NewQueryID(nil); err == nil {
		t.Error("NewQueryID accepted nil reader")
	}
	if _, err := ids.NewQueryID(bytes.NewReader(make([]byte, ids.QueryIDSize))); err == nil {
		t.Error("NewQueryID accepted all zeros")
	}
	raw := id.Bytes()
	rt, err := ids.QueryIDFromBytes(raw[:])
	if err != nil || rt != id {
		t.Fatalf("QueryIDFromBytes = (%v, %v), want %v", rt, err, id)
	}
	parsed, err := ids.ParseQueryID(strings.ToUpper(id.String()))
	if err != nil || parsed != id {
		t.Fatalf("ParseQueryID(upper) = (%v, %v), want %v", parsed, err, id)
	}
	marshaled, err := id.MarshalText()
	if err != nil || string(marshaled) != id.String() {
		t.Fatalf("MarshalText = (%q, %v), want %q", marshaled, err, id.String())
	}
	var zero ids.QueryID
	if _, err := zero.MarshalText(); err == nil {
		t.Error("zero QueryID.MarshalText succeeded, want error")
	}
	sentinel := id
	if err := sentinel.UnmarshalText([]byte("00000000-0000-0000-0000-000000000000")); err == nil || sentinel != id {
		t.Fatalf("UnmarshalText(zero) = (%v, %v), want error and unchanged receiver", sentinel, err)
	}
	if err := sentinel.UnmarshalText(marshaled); err != nil || sentinel != id {
		t.Fatalf("UnmarshalText(valid) = (%v, %v), want %v", sentinel, err, id)
	}

	sum := sha256.Sum256([]byte("SELECT 1"))
	fp := ids.StatementFingerprint(sum)
	if fp.String() != hex.EncodeToString(sum[:]) || len(fp.String()) != 64 {
		t.Fatalf("StatementFingerprint.String() = %q", fp.String())
	}

	for _, tc := range []struct {
		in   ids.EpochMicros
		want ids.StatsPeriodStart
	}{
		{0, 0},
		{1, 0},
		{ids.EpochMicros(ids.StatsPeriodMicros - 1), 0},
		{ids.EpochMicros(ids.StatsPeriodMicros), ids.StatsPeriodStart(ids.StatsPeriodMicros)},
		{-1, ids.StatsPeriodStart(-ids.StatsPeriodMicros)},
		{ids.EpochMicros(-ids.StatsPeriodMicros), ids.StatsPeriodStart(-ids.StatsPeriodMicros)},
		{ids.EpochMicros(-ids.StatsPeriodMicros - 1), ids.StatsPeriodStart(-2 * ids.StatsPeriodMicros)},
	} {
		got := ids.StatsPeriodStartOf(tc.in)
		if got != tc.want || !got.IsAligned() || got.EpochMicros() != ids.EpochMicros(tc.want) {
			t.Errorf("StatsPeriodStartOf(%d) = %d (aligned=%t), want %d", tc.in, got, got.IsAligned(), tc.want)
		}
	}
	if (ids.StatsPeriodStart(1)).IsAligned() {
		t.Error("StatsPeriodStart(1).IsAligned() = true, want false")
	}
}

func FuzzParseTag(f *testing.F) {
	f.Add("checkout.create_order")
	f.Add("a..b")
	f.Add("")
	f.Add(strings.Repeat("a", ids.TagMaxBytes))
	f.Fuzz(func(t *testing.T, s string) {
		var tag ids.Tag
		var err error
		fuzzcheck.Alloc(t, len(s), func() {
			tag, err = ids.ParseTag(s)
		})
		if err != nil {
			return
		}
		if tag.String() != s {
			t.Fatalf("ParseTag(%q).String() = %q", s, tag.String())
		}
		if _, err := ids.ParseOptionalTag(s); err != nil {
			t.Fatalf("ParseOptionalTag(%q) failed after ParseTag succeeded: %v", s, err)
		}
	})
}

func FuzzDecodeQueryID(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add(make([]byte, ids.QueryIDSize))
	f.Add([]byte(nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		var id ids.QueryID
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			id, err = ids.QueryIDFromBytes(data)
		})
		if err != nil {
			return
		}
		raw := id.Bytes()
		if !bytes.Equal(raw[:], data) {
			t.Fatalf("QueryID round-trip bytes = %x, want %x", raw[:], data)
		}
	})
}

func FuzzParseQueryID(f *testing.F) {
	f.Add("019512ef-0000-7000-8000-000000000001")
	f.Add("00000000-0000-0000-0000-000000000000")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		var id ids.QueryID
		var err error
		fuzzcheck.Alloc(t, len(s), func() {
			id, err = ids.ParseQueryID(s)
		})
		if err != nil {
			return
		}
		if got := id.String(); got != strings.ToLower(s) {
			t.Fatalf("ParseQueryID(%q).String() = %q", s, got)
		}
	})
}
