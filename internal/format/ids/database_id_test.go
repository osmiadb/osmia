package ids_test

import (
	"bytes"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestDatabaseIDConstructorsAndFormatting(t *testing.T) {
	id, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		t.Fatalf("NewDatabaseID: %v", err)
	}
	if _, err := ids.NewDatabaseID(nil); err == nil {
		t.Error("NewDatabaseID accepted nil reader")
	}
	if _, err := ids.NewDatabaseID(bytes.NewReader(make([]byte, ids.DatabaseIDSize))); err == nil {
		t.Error("NewDatabaseID accepted 16 zero bytes")
	}
	raw := id.Bytes()
	if raw == ([ids.DatabaseIDSize]byte{}) {
		t.Fatal("NewDatabaseID returned all zeros")
	}
	var _ dberr.Named = id
	if got := id.IdentName(); got != id.String() {
		t.Fatalf("IdentName = %q, want %q", got, id.String())
	}
	if id.String() != strings.ToLower(id.String()) {
		t.Fatalf("String = %q, want lowercase", id.String())
	}
	fromBytes, err := ids.DatabaseIDFromBytes(raw[:])
	if err != nil || fromBytes != id {
		t.Fatalf("DatabaseIDFromBytes = %v, %v, want %v", fromBytes, err, id)
	}
	fromText, err := ids.ParseDatabaseID(strings.ToUpper(id.String()))
	if err != nil || fromText != id {
		t.Fatalf("ParseDatabaseID(upper) = %v, %v, want %v", fromText, err, id)
	}
	if fromText.String() != id.String() {
		t.Fatalf("ParseDatabaseID(upper).String() = %q, want %q", fromText.String(), id.String())
	}

	var zeros [ids.DatabaseIDSize]byte
	if _, err := ids.DatabaseIDFromBytes(zeros[:]); err == nil {
		t.Error("DatabaseIDFromBytes accepted 16 zero bytes")
	}
	if _, err := ids.DatabaseIDFromBytes(zeros[:15]); err == nil {
		t.Error("DatabaseIDFromBytes accepted 15 bytes")
	}
	if _, err := ids.DatabaseIDFromBytes(make([]byte, 17)); err == nil {
		t.Error("DatabaseIDFromBytes accepted 17 bytes")
	}
	for _, bad := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		"019512ef000070008000000000000001",
		"{019512ef-0000-7000-8000-000000000001}",
		"urn:uuid:019512ef-0000-7000-8000-000000000001",
		"019512ef-0000-7000-8000-00000000000g",
	} {
		if _, err := ids.ParseDatabaseID(bad); err == nil {
			t.Errorf("ParseDatabaseID(%q) succeeded, want error", bad)
		}
	}
}

func FuzzDecodeDatabaseID(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add(make([]byte, ids.DatabaseIDSize))
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var id ids.DatabaseID
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			id, err = ids.DatabaseIDFromBytes(data)
		})
		if err != nil {
			return
		}
		raw := id.Bytes()
		if !bytes.Equal(raw[:], data) {
			t.Fatalf("round-trip bytes = %x, want %x", raw[:], data)
		}
		if raw == ([ids.DatabaseIDSize]byte{}) {
			t.Fatal("DatabaseIDFromBytes accepted all zeros")
		}
		parsed, err := ids.ParseDatabaseID(id.String())
		if err != nil || parsed != id {
			t.Fatalf("ParseDatabaseID(%q) = %v, %v, want %v", id.String(), parsed, err, id)
		}
	})
}

func FuzzParseDatabaseID(f *testing.F) {
	f.Add("019512ef-0000-7000-8000-000000000001")
	f.Add("019512EF-0000-7000-8000-000000000001")
	f.Add("00000000-0000-0000-0000-000000000000")
	f.Add("{019512ef-0000-7000-8000-000000000001}")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		var id ids.DatabaseID
		var err error
		fuzzcheck.Alloc(t, len(s), func() {
			id, err = ids.ParseDatabaseID(s)
		})
		if err != nil {
			return
		}
		if id.Bytes() == ([ids.DatabaseIDSize]byte{}) {
			t.Fatalf("ParseDatabaseID(%q) accepted all zeros", s)
		}
		if got := id.String(); got != strings.ToLower(s) {
			t.Fatalf("ParseDatabaseID(%q).String() = %q, want %q", s, got, strings.ToLower(s))
		}
		raw := id.Bytes()
		rt, err := ids.DatabaseIDFromBytes(raw[:])
		if err != nil || rt != id {
			t.Fatalf("DatabaseIDFromBytes round-trip = %v, %v, want %v", rt, err, id)
		}
	})
}
