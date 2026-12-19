package bind

import (
	"errors"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// caseGrowth bounds the bytes of the case mapping of every character, so
// mapCase never skips the count of a result over the limit.
func TestCaseGrowthBoundsTheMappingOfEveryCharacter(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		n := utf8.RuneLen(r)
		for _, to := range []func(rune) rune{unicode.ToLower, unicode.ToUpper} {
			if m := utf8.RuneLen(to(r)); m > caseGrowth(n) {
				t.Errorf("%U maps to %U of %d bytes, over the bound %d", r, to(r), m, caseGrowth(n))
			}
		}
	}
}

// A case mapping whose result has exactly the size of the limit succeeds,
// and one whose result is one byte larger fails with SIZE_LIMIT_EXCEEDED,
// though the argument is smaller than the limit. U+023A has two bytes, and
// its lower case U+2C65 has three.
func TestACaseMappingThatGrowsOverTheLimitFails(t *testing.T) {
	// The result of k characters has 3k bytes, and a STRING of n bytes
	// takes account.BytesMemorySize(n).
	k := (computedMax - account.ValueSlotBytes) / 3
	pad := computedMax - account.ValueSlotBytes - 3*k
	if account.BytesMemorySize(3*k+pad) != computedMax {
		t.Fatalf("account.BytesMemorySize(%d) = %d, want %d", 3*k+pad, account.BytesMemorySize(3*k+pad), computedMax)
	}
	s := strings.Repeat("Ⱥ", k) + strings.Repeat("a", pad)
	got, err := mapCase(s, unicode.ToLower, dberr.Sprintf("the function lower"), 7)
	if err != nil {
		t.Fatalf("a result of exactly %d bytes: %v, want no error", computedMax, err)
	}
	if want := strings.Repeat("ⱥ", k) + strings.Repeat("a", pad); got != want {
		t.Errorf("the result of %d bytes is not the lower case of the argument", len(got))
	}
	_, err = mapCase(s+"a", unicode.ToLower, dberr.Sprintf("the function lower"), 7)
	var e *dberr.Error
	if !errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("a result of %d bytes: %v, want SIZE_LIMIT_EXCEEDED", computedMax+1, err)
	}
	if !strings.Contains(e.Error(), "the function lower at the offset 7") {
		t.Errorf("the message %q does not name the function and its offset", e.Error())
	}
}

// substringOf counts characters, not bytes, and stops at the end of the
// string.
func TestSubstringCountsCharacters(t *testing.T) {
	for _, c := range []struct {
		s             string
		start, length int64
		want          string
	}{
		{"héllo", 2, 3, "éll"},
		{"héllo", 1, -1, "héllo"},
		{"héllo", 5, -1, "o"},
		{"héllo", 6, -1, ""},
		{"héllo", 6, 0, ""},
		{"héllo", 1 << 62, 1, ""},
		{"héllo", 4, 1 << 62, "lo"},
		{"日本語", 2, 0, ""},
		{"", 1, 1, ""},
	} {
		if got := substringOf(c.s, c.start, c.length); got != c.want {
			t.Errorf("substringOf(%q, %d, %d) = %q, want %q", c.s, c.start, c.length, got, c.want)
		}
	}
}
