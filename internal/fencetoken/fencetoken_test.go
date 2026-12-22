package fencetoken

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// counting is the 32 bytes 0, 1, ..., 31.
var counting = func() []byte {
	b := make([]byte, 32)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}()

const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

// The tokens of the bytes 0 to 31 are fixed vectors that another program
// computed: the base64url encoding without padding, and the SHA-256 digest
// of the ASCII bytes of the token.
func TestGenerateGivesTheFixedVectors(t *testing.T) {
	fence, err := GenerateFenceToken(bytes.NewReader(counting))
	if err != nil {
		t.Fatal(err)
	}
	if want := "osmia_fence_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"; fence != want {
		t.Errorf("GenerateFenceToken = %q, want %q", fence, want)
	}
	d, err := Parse(fence)
	if err != nil {
		t.Fatalf("Parse(GenerateFenceToken): %v", err)
	}
	if sum := d.Sum(); !d.Has() || hex.EncodeToString(sum[:]) != "5a81fd1821900bb9acecd068a6ab2da10a478d04983884c38db6a9d3bee51bef" {
		t.Errorf("Parse(%q) = %x, has %t; want the SHA-256 digest of the token", fence, sum, d.Has())
	}

	token, sum, err := GenerateStaticToken(bytes.NewReader(counting))
	if err != nil {
		t.Fatal(err)
	}
	if want := "osmia_tok_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"; token != want {
		t.Errorf("GenerateStaticToken token = %q, want %q", token, want)
	}
	if want := "365793c8c3d70ad1766e2328cb58868541e6252ba3fd45f487e7dce09680bf53"; sum != want {
		t.Errorf("GenerateStaticToken sha256 = %q, want %q", sum, want)
	}
}

// Every token that GenerateFenceToken makes parses, whatever the random
// bytes are, and two tokens have two digests.
func TestEachGeneratedFenceTokenParses(t *testing.T) {
	seen := map[[32]byte]bool{}
	for i := range 256 {
		b := bytes.Repeat([]byte{byte(i)}, 32)
		b[31] = byte(255 - i)
		token, err := GenerateFenceToken(bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		if len(token) != FenceTokenLen {
			t.Fatalf("GenerateFenceToken = %q, %d bytes, want %d", token, len(token), FenceTokenLen)
		}
		d, err := Parse(token)
		if err != nil {
			t.Fatalf("Parse(%q): %v", token, err)
		}
		if d.Sum() != sha256.Sum256([]byte(token)) {
			t.Errorf("Parse(%q) is not the SHA-256 digest of the token", token)
		}
		if seen[d.Sum()] {
			t.Errorf("Parse(%q) gives the digest of another token", token)
		}
		seen[d.Sum()] = true
	}
}

// The empty fence_token is no token.
func TestParseOfTheEmptyTextIsNoToken(t *testing.T) {
	d, err := Parse("")
	if err != nil || d.Has() || d != (Digest{}) {
		t.Errorf("Parse(\"\") = %v, %v; want the zero Digest", d, err)
	}
}

// Of the 64 characters of base64url, only the 16 whose 2 low bits are 0
// end a fence token: the last character holds 4 bits of the last byte, and
// 2 bits that no byte uses.
func TestOnlyACanonicalLastCharacterEndsAFenceToken(t *testing.T) {
	head := FencePrefix + strings.Repeat("A", 42)
	for i, c := range alphabet {
		_, err := Parse(head + string(c))
		if canonical := i%4 == 0; canonical != (err == nil) {
			t.Errorf("Parse with the last character %q: %v, want canonical %t", c, err, canonical)
		}
	}
}

func TestParseRefusesTextThatIsNotAFenceToken(t *testing.T) {
	valid := FencePrefix + strings.Repeat("A", 43)
	for _, raw := range []string{
		valid[:FenceTokenLen-1],
		valid + "A",
		valid + "=",
		FencePrefix + strings.Repeat("A", 42) + "=",
		strings.Replace(valid, "osmia_fence_", "osmia_fencE_", 1),
		strings.Replace(valid, "osmia_fence_", "osmia_tok_AA", 1),
		FencePrefix + strings.Repeat("A", 42) + "+",
		FencePrefix + strings.Repeat("A", 42) + "/",
		FencePrefix + strings.Repeat("A", 21) + "\n" + strings.Repeat("A", 21),
		FencePrefix + strings.Repeat("A", 21) + "\r" + strings.Repeat("A", 21),
		FencePrefix + strings.Repeat("A", 21) + " " + strings.Repeat("A", 21),
		FencePrefix + strings.Repeat("A", 40) + "\xff\xfe",
		" " + valid[1:],
		strings.ToUpper(valid),
		"osmia_tok_" + strings.Repeat("A", 45),
	} {
		d, err := Parse(raw)
		var e *dberr.Error
		if !errors.As(err, &e) || e.Reason() != reasons.InvalidValue {
			t.Errorf("Parse(%q) = %v, want INVALID_VALUE", raw, err)
			continue
		}
		if d.Has() {
			t.Errorf("Parse(%q) failed with a digest", raw)
		}
		if strings.Contains(err.Error(), raw) || strings.Contains(err.Error(), raw[len(FencePrefix):]) {
			t.Errorf("the error of Parse(%q) has the text: %v", raw, err)
		}
	}
}

// A Digest holds no text of the token, and prints none.
func TestADigestPrintsNoToken(t *testing.T) {
	token, err := GenerateFenceToken(bytes.NewReader(counting))
	if err != nil {
		t.Fatal(err)
	}
	d, err := Parse(token)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(d).(fmt.Stringer); ok {
		t.Error("Digest has a method String")
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%x", "%q"} {
		if got := fmt.Sprintf(format, d); strings.Contains(got, token[len(FencePrefix):]) {
			t.Errorf("Sprintf(%q, d) = %q has the token", format, got)
		}
	}
}

// A failure to read the random bytes is the error of Generate, which makes
// no token of fewer bytes.
func TestGenerateFailsWhenTheRandomBytesFail(t *testing.T) {
	short := bytes.NewReader(counting[:31])
	if token, err := GenerateFenceToken(short); !errors.Is(err, io.ErrUnexpectedEOF) || token != "" {
		t.Errorf("GenerateFenceToken of 31 bytes = %q, %v; want io.ErrUnexpectedEOF", token, err)
	}
	broken := errors.New("broken")
	token, sum, err := GenerateStaticToken(failingReader{broken})
	if !errors.Is(err, broken) || token != "" || sum != "" {
		t.Errorf("GenerateStaticToken of a failing reader = %q, %q, %v; want the error", token, sum, err)
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

func TestParseStaticTokenAndBearerSecret(t *testing.T) {
	token, hexSum, err := GenerateStaticToken(bytes.NewReader(counting))
	if err != nil {
		t.Fatal(err)
	}
	got, err := ParseStaticToken(token)
	if err != nil {
		t.Fatalf("ParseStaticToken(valid): %v", err)
	}
	gotSum := got.Sum()
	if hex.EncodeToString(gotSum[:]) != hexSum {
		t.Errorf("ParseStaticToken digest mismatch, want %s", hexSum)
	}
	for _, format := range []string{"%s", "%v", "%+v", "%#v"} {
		if rendered := fmt.Sprintf(format, got); strings.Contains(rendered, hexSum) {
			t.Errorf("fmt.Sprintf(%q, digest) leaked digest: %q", format, rendered)
		}
	}

	// Only canonical trailing base64url characters (low 2 bits == 0) are accepted.
	head := StaticPrefix + strings.Repeat("A", 42)
	for i, c := range alphabet {
		_, err := ParseStaticToken(head + string(c))
		if canonical := i%4 == 0; canonical != (err == nil) {
			t.Errorf("ParseStaticToken with last char %q: %v, want canonical %t", c, err, canonical)
		}
	}

	// Reject malformed inputs without echoing raw input bytes.
	valid := StaticPrefix + strings.Repeat("A", 43)
	for _, raw := range []string{
		"",
		valid[:StaticTokenLen-1],
		valid + "A",
		valid + "=",
		FencePrefix + strings.Repeat("A", 43),
		StaticPrefix + strings.Repeat("A", 42) + "+",
		StaticPrefix + strings.Repeat("A", 42) + "/",
		"a.b.c",
	} {
		sum, err := ParseStaticToken(raw)
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.InvalidValue {
			t.Errorf("ParseStaticToken(%q) = %v, want INVALID_VALUE", raw, err)
			continue
		}
		if sum != (StaticDigest{}) {
			t.Errorf("ParseStaticToken(%q) returned non-zero digest on failure", raw)
		}
		if raw != "" && strings.Contains(err.Error(), raw) {
			t.Errorf("ParseStaticToken(%q) echoed input: %v", raw, err)
		}
	}

	sec := NewBearerSecret(token)
	if sec.Raw() != token {
		t.Errorf("BearerSecret.Raw() = mismatch")
	}
	for _, format := range []string{"%s", "%v", "%+v", "%#v"} {
		if rendered := fmt.Sprintf(format, sec); strings.Contains(rendered, token) || strings.Contains(rendered, token[len(StaticPrefix):]) {
			t.Errorf("fmt.Sprintf(%q, sec) leaked secret: %q", format, rendered)
		}
	}
	if sec.String() != redacted || sec.GoString() != redacted {
		t.Errorf("BearerSecret String/GoString = %q / %q, want %q", sec.String(), sec.GoString(), redacted)
	}
}
