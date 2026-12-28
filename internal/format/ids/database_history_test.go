package ids_test

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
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
	text, err := hid.MarshalText()
	if err != nil || string(text) != hid.String() {
		t.Fatalf("MarshalText = %q, %v; want %q", text, err, hid.String())
	}
	var unmarshaled ids.HistoryID
	if err := unmarshaled.UnmarshalText(text); err != nil || unmarshaled != hid {
		t.Fatalf("UnmarshalText = %v, %v; want %v", unmarshaled, err, hid)
	}
	if _, err := (ids.HistoryID{}).MarshalText(); err == nil {
		t.Error("zero HistoryID.MarshalText succeeded, want error")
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
		badID := hid
		if err := badID.UnmarshalText([]byte(bad)); err == nil {
			t.Errorf("UnmarshalText(%q) succeeded, want error", bad)
		}
		if badID != hid {
			t.Errorf("UnmarshalText(%q) changed the receiver to %v, want %v", bad, badID, hid)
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

	if ids.DatabaseHistorySize != 40 {
		t.Fatalf("DatabaseHistorySize = %d, want 40", ids.DatabaseHistorySize)
	}
	dhNum7, err := ids.NewDatabaseHistory(dbID, 7, hid)
	if err != nil {
		t.Fatalf("NewDatabaseHistory(7): %v", err)
	}
	encoded := dhNum7.Bytes()
	if gotNum := binary.BigEndian.Uint64(encoded[ids.DatabaseIDSize : ids.DatabaseIDSize+8]); gotNum != 7 {
		t.Fatalf("encoded history number = %d, want big-endian 7", gotNum)
	}
	decoded, err := ids.DatabaseHistoryFromBytes(encoded[:])
	if err != nil || decoded != dhNum7 {
		t.Fatalf("DatabaseHistoryFromBytes = (%v, %v), want (%v, nil)", decoded, err, dhNum7)
	}
	for _, length := range []int{0, 16, 39, 41} {
		if _, err := ids.DatabaseHistoryFromBytes(make([]byte, length)); err == nil {
			t.Errorf("DatabaseHistoryFromBytes accepted %d bytes", length)
		}
	}
	for _, tc := range []struct {
		name string
		edit func(*[ids.DatabaseHistorySize]byte)
	}{
		{"zero_db_id", func(b *[ids.DatabaseHistorySize]byte) { clear(b[:ids.DatabaseIDSize]) }},
		{"zero_number", func(b *[ids.DatabaseHistorySize]byte) { clear(b[ids.DatabaseIDSize : ids.DatabaseIDSize+8]) }},
		{"zero_history_id", func(b *[ids.DatabaseHistorySize]byte) { clear(b[ids.DatabaseIDSize+8:]) }},
		{"all_zeros", func(b *[ids.DatabaseHistorySize]byte) { clear(b[:]) }},
	} {
		b := encoded
		tc.edit(&b)
		if _, err := ids.DatabaseHistoryFromBytes(b[:]); err == nil {
			t.Errorf("DatabaseHistoryFromBytes(%s) succeeded, want error", tc.name)
		}
	}
}

func FuzzDatabaseHistoryFromBytes(f *testing.F) {
	var valid [ids.DatabaseHistorySize]byte
	valid[0] = 1
	valid[ids.DatabaseIDSize+7] = 1
	valid[ids.DatabaseIDSize+8] = 2
	f.Add(valid[:])
	f.Add(make([]byte, ids.DatabaseIDSize))
	f.Add(make([]byte, ids.DatabaseHistorySize))
	f.Add([]byte(nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		var dh ids.DatabaseHistory
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			dh, err = ids.DatabaseHistoryFromBytes(data)
		})
		if err != nil {
			return
		}
		if err := dh.Validate(); err != nil {
			t.Fatalf("DatabaseHistoryFromBytes accepted invalid value: %v", err)
		}
		raw := dh.Bytes()
		if !bytes.Equal(raw[:], data) {
			t.Fatalf("round-trip bytes = %x, want %x", raw[:], data)
		}
	})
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
		text, err := id.MarshalText()
		if err != nil || string(text) != s {
			t.Fatalf("MarshalText = %q, %v, want %q", text, err, s)
		}
		var um ids.HistoryID
		var umErr error
		fuzzcheck.Alloc(t, len(text), func() {
			umErr = um.UnmarshalText(text)
		})
		if umErr != nil || um != id {
			t.Fatalf("UnmarshalText(%q) = %v, %v, want %v", text, um, umErr, id)
		}
	})
}
