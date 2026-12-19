package uuidvalue

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Parse reads each UUID of RFC 9562 in the standard form, in lowercase and
// in the uppercase text that the RFC writes for some of them, as one UUID.
// The version, the variant, and the timestamp of UUIDv7 are in the bits where
// the RFC puts them. String writes the lowercase standard form back.
func TestParseReadsTheUUIDsOfRFC9562(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "rfc9562.txt"))
	if err != nil {
		t.Fatal(err)
	}
	uuids := 0
	for line := range strings.Lines(string(b)) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		uuids++
		fields := strings.Fields(line)
		section, version, written := fields[0], fields[1], fields[2]
		lower := strings.ToLower(written)
		u, perr := Parse(lower)
		if perr != nil {
			t.Errorf("Parse(%q) of the section %s: %v", lower, section, perr)
			continue
		}
		if got := u.String(); got != lower {
			t.Errorf("the UUID of the section %s is written %q, want %q", section, got, lower)
		}
		switch version {
		case "nil":
			if u != uuid.Nil() {
				t.Errorf("the UUID of the section %s is %v, want the Nil UUID", section, u)
			}
		case "max":
			if u != uuid.Max() {
				t.Errorf("the UUID of the section %s is %v, want the Max UUID", section, u)
			}
		default:
			if got := strconv.Itoa(int(u[6] >> 4)); got != version {
				t.Errorf("the UUID of the section %s has the version %s, want %s", section, got, version)
			}
			if got := u[8] >> 6; got != 0b10 {
				t.Errorf("the UUID of the section %s has the variant %#b, want 0b10", section, got)
			}
		}
		if len(fields) > 3 {
			var ms [8]byte
			copy(ms[2:], u[:6])
			if got := strconv.FormatUint(binary.BigEndian.Uint64(ms[:]), 10); got != fields[3] {
				t.Errorf("the UUID of the section %s has the unix_ts_ms %s, want %s", section, got, fields[3])
			}
		}
		for _, text := range []string{written, strings.ToUpper(written)} {
			if got, err := Parse(text); err != nil || got != u {
				t.Errorf("Parse(%q) of the section %s = %v, %v, want %v", text, section, got, err, u)
			}
		}
	}
	if uuids != 11 {
		t.Errorf("rfc9562.txt has %d UUIDs, want 11", uuids)
	}
}

// Parse refuses each text that is not the standard form with
// INVALID_VALUE, and the message names the form, without a part of the text.
func TestParseRefusesOtherForms(t *testing.T) {
	const of = "the parameter 1 of the statement 1"
	const id = "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"
	for _, c := range []struct{ in, problem string }{
		{"0193a4b2-7c1e-7d3f-9a2b-4G5d6e7f8091", "has a byte at the byte offset 25 that is not a hexadecimal digit"},
		{strings.ReplaceAll(id, "-", ""), "has 32 bytes, not 36"},
		{"{" + id + "}", "has 38 bytes, not 36"},
		{"urn:uuid:" + id, "has 45 bytes, not 36"},
		{" " + id, "has 37 bytes, not 36"},
		{id + " ", "has 37 bytes, not 36"},
		{id + "\n", "has 37 bytes, not 36"},
		{" " + id[1:], "has a byte at the byte offset 0 that is not a hexadecimal digit"},
		{id[:35] + " ", "has a byte at the byte offset 35 that is not a hexadecimal digit"},
		{"", "has 0 bytes, not 36"},
		{"0193a4b27-c1e-7d3f-9a2b-4c5d6e7f8091", "has a byte at the byte offset 8 that is not a hyphen"},
		{"0193a4b2-7c1e-7d3f-9a2b4-c5d6e7f8091", "has a byte at the byte offset 23 that is not a hyphen"},
		{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f809g", "has a byte at the byte offset 35 that is not a hexadecimal digit"},
		{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f80é", "has a byte at the byte offset 34 that is not a hexadecimal digit"},
		{"0193a4b2_7c1e_7d3f_9a2b_4c5d6e7f8091", "has a byte at the byte offset 8 that is not a hyphen"},
		{"0193a4b2-7c1e-7d3f-9a2b--c5d6e7f8091", "has a byte at the byte offset 24 that is not a hexadecimal digit"},
	} {
		u, err := Parse(c.in)
		if err == nil {
			t.Errorf("Parse(%q) = %v, want an error", c.in, u)
			continue
		}
		e := err.DBError(dberr.Sprintf(of))
		if want := of + " is not a UUID in the standard form of 36 characters with hyphens, such as 0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091: it " + c.problem; e.Reason() != reasons.InvalidValue || e.Error() != want {
			t.Errorf("Parse(%q) fails with %v %q, want INVALID_VALUE %q", c.in, e.Reason(), e.Error(), want)
		}
		if want := "the text is not a UUID in the standard form of 36 characters with hyphens, such as 0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091: it " + c.problem; err.Error() != want {
			t.Errorf("the error of Parse(%q) is %q, want %q", c.in, err.Error(), want)
		}
	}
}

// Parse reads a text exactly when it is the text that String writes for some
// UUID, in lowercase or with some digits in uppercase: the standard parser
// reads it, and it has 36 bytes with hyphens.
func FuzzParse(f *testing.F) {
	for _, s := range []string{"0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091", "0193a4b27c1e7d3f9a2b4c5d6e7f8091", "{0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091}", "urn:uuid:0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "00000000-0000-0000-0000-000000000000"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		u, err := Parse(s)
		std, stdErr := uuid.Parse(s)
		want := stdErr == nil && std.String() == strings.ToLower(s)
		if got := err == nil; got != want {
			t.Fatalf("Parse(%q) = %v, %v, want an error: %t", s, u, err, !want)
		}
		if err == nil && (u != std || !strings.EqualFold(u.String(), s)) {
			t.Fatalf("Parse(%q) = %v, want %v", s, u, std)
		}
	})
}
