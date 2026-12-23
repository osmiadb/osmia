package authmanifest

import (
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzParseAuthManifest(f *testing.F) {
	seeds := [][]byte{
		[]byte("version = 1\n"),
		[]byte("version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = { env = \"TOK_SHA\" }\n"),
		[]byte("version = 1\n[[token]]\nname = \"a\"\nrole = \"read_all\"\nsha256 = \"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\"\nexpires_at = \"2027-03-31T00:00:00Z\"\n"),
		[]byte("version = 1\n[[token_issuer]]\nname = \"i1\"\nissuer = \"https://idp.example.com\"\njwks_url = \"https://idp.example.com/jwks.json\"\naudience = \"osmia\"\nroles = [\"read_all\", \"monitor\"]\nrole_claim = \"roles\"\ntenant_type = \"public.ws\"\ntenant_claim = \"ws_id\"\n"),
		[]byte("version = 1\n[[token]]\nsha256 = {\n env = \"X\" }\n"),
		[]byte("version = 1\n[[token]]\nsha256 = { env = \"X\", }\n"),
		[]byte("version = 1\n[[token]]\nsha256 = \"\\x41\"\n"),
		[]byte("version = 1\n[[token]]\nsha256 = \"\\e\"\n"),
		[]byte("version = 1\n[[token]]\nname = \"a\"\nname = \"b\"\n"),
		[]byte("version = 1\n[token]\nname = \"a\"\n"),
		[]byte("version = 1\n"),
		[]byte("broken = \"unterminated"),
		[]byte("0"),
		[]byte("0=0\n[[token]] "),
		[]byte("0=0\n[[token]]\n0=0\n[[token]]"),
		[]byte{0xff, 0xfe, 0x00, 0x01},
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var (
			m     Manifest
			diags []Diagnostic
		)
		// go-toml/v2/unstable.Parser allocates a fixed 64-node initial arena
		// (4,096 bytes) on the first expression regardless of input size; use
		// max(len(data), 16) so 1-byte inputs fit the arena plus the returned
		// Diagnostic while larger inputs enforce linear bytes-per-input bounds.
		fuzzcheck.AllocPerByte(t, max(len(data), 16), 128, func() {
			m, diags = Parse(data)
		})
		for _, d := range diags {
			if d.Span.Line < 1 || d.Span.Column < 1 {
				t.Fatalf("diagnostic has invalid span %+v", d.Span)
			}
		}
		if len(diags) == 0 && m.Version != 1 {
			t.Fatalf("Parse succeeded with version %d, want 1", m.Version)
		}
	})
}
