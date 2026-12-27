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

func TestDatabaseHistoryConstructorsAndValidation(t *testing.T) {
	dbID, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hid, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var _ dberr.Named = hid
	if got := hid.IdentName(); got != hid.String() {
		t.Fatalf("HistoryID.IdentName = %q, want %q", got, hid.String())
	}
	if len(hid.String()) != 32 || hid.String() != strings.ToLower(hid.String()) {
		t.Fatalf("HistoryID.String = %q, want 32 lowercase hex chars", hid.String())
	}
	raw := hid.Bytes()
	fromBytes, err := ids.HistoryIDFromBytes(raw[:])
	if err != nil || fromBytes != hid {
		t.Fatalf("HistoryIDFromBytes = %v, %v; want %v", fromBytes, err, hid)
	}
	fromText, err := ids.ParseHistoryID(hid.String())
	if err != nil || fromText != hid {
		t.Fatalf("ParseHistoryID = %v, %v; want %v", fromText, err, hid)
	}

	if _, err := ids.NewHistoryID(nil); err == nil {
		t.Error("NewHistoryID accepted nil reader")
	}
	if _, err := ids.NewHistoryID(bytes.NewReader(make([]byte, ids.HistoryIDSize))); err == nil {
		t.Error("NewHistoryID accepted all zeros")
	}
	if _, err := ids.HistoryIDFromBytes(make([]byte, ids.HistoryIDSize)); err == nil {
		t.Error("HistoryIDFromBytes accepted all zeros")
	}
	if _, err := ids.HistoryIDFromBytes(make([]byte, 15)); err == nil {
		t.Error("HistoryIDFromBytes accepted 15 bytes")
	}
	for _, bad := range []string{
		"",
		strings.Repeat("0", 32),
		strings.Repeat("a", 31),
		strings.Repeat("a", 33),
		strings.ToUpper(hid.String()),
		"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
	} {
		if _, err := ids.ParseHistoryID(bad); err == nil {
			t.Errorf("ParseHistoryID(%q) succeeded, want error", bad)
		}
	}

	dh, err := ids.NewDatabaseHistory(dbID, 1, hid)
	if err != nil {
		t.Fatalf("NewDatabaseHistory: %v", err)
	}
	if dh.DatabaseID() != dbID || dh.Number() != 1 || dh.HistoryID() != hid {
		t.Fatalf("DatabaseHistory getters = (%v, %d, %v), want (%v, 1, %v)", dh.DatabaseID(), dh.Number(), dh.HistoryID(), dbID, hid)
	}

	if _, err := ids.NewDatabaseHistory(ids.DatabaseID{}, 1, hid); err == nil {
		t.Error("NewDatabaseHistory accepted zero DatabaseID")
	}
	if _, err := ids.NewDatabaseHistory(dbID, 0, hid); err == nil {
		t.Error("NewDatabaseHistory accepted history number 0")
	}
	if _, err := ids.NewDatabaseHistory(dbID, 1, ids.HistoryID{}); err == nil {
		t.Error("NewDatabaseHistory accepted zero HistoryID")
	}
	if err := (ids.DatabaseHistory{}).Validate(); err == nil {
		t.Error("zero DatabaseHistory passed Validate")
	}
}

func FuzzDecodeHistoryID(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add(make([]byte, ids.HistoryIDSize))
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var id ids.HistoryID
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			id, err = ids.HistoryIDFromBytes(data)
		})
		if err != nil {
			return
		}
		raw := id.Bytes()
		if !bytes.Equal(raw[:], data) {
			t.Fatalf("round-trip bytes = %x, want %x", raw[:], data)
		}
		if raw == ([ids.HistoryIDSize]byte{}) {
			t.Fatal("HistoryIDFromBytes accepted all zeros")
		}
		parsed, err := ids.ParseHistoryID(id.String())
		if err != nil || parsed != id {
			t.Fatalf("ParseHistoryID(%q) = %v, %v, want %v", id.String(), parsed, err, id)
		}
	})
}

func FuzzParseHistoryID(f *testing.F) {
	f.Add("0123456789abcdef0123456789abcdef")
	f.Add("0123456789ABCDEF0123456789ABCDEF")
	f.Add("00000000000000000000000000000000")
	f.Add("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		var id ids.HistoryID
		var err error
		fuzzcheck.Alloc(t, len(s), func() {
			id, err = ids.ParseHistoryID(s)
		})
		if err != nil {
			return
		}
		if id.Bytes() == ([ids.HistoryIDSize]byte{}) {
			t.Fatalf("ParseHistoryID(%q) accepted all zeros", s)
		}
		if got := id.String(); got != s {
			t.Fatalf("ParseHistoryID(%q).String() = %q, want %q", s, got, s)
		}
		raw := id.Bytes()
		rt, err := ids.HistoryIDFromBytes(raw[:])
		if err != nil || rt != id {
			t.Fatalf("HistoryIDFromBytes round-trip = %v, %v, want %v", rt, err, id)
		}
	})
}
