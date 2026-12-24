package ids_test

import (
	"bytes"
	"crypto/rand"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func TestWatchIDConstructorsAndFormatting(t *testing.T) {
	id, err := ids.NewWatchID(rand.Reader)
	if err != nil {
		t.Fatalf("NewWatchID: %v", err)
	}
	if _, err := ids.NewWatchID(nil); err == nil {
		t.Error("NewWatchID accepted nil reader")
	}
	if _, err := ids.NewWatchID(bytes.NewReader(make([]byte, ids.WatchIDSize))); err == nil {
		t.Error("NewWatchID accepted 16 zero bytes")
	}
	if _, err := ids.NewWatchID(bytes.NewReader([]byte{1, 2, 3})); err == nil {
		t.Error("NewWatchID accepted short reader")
	}
	raw := id.Bytes()
	if raw == ([ids.WatchIDSize]byte{}) {
		t.Fatal("NewWatchID returned all zeros")
	}
	var _ dberr.Named = id
	if got := id.IdentName(); got != id.String() {
		t.Fatalf("IdentName = %q, want %q", got, id.String())
	}
	if got := id.UUID(); got != uuid.UUID(raw) {
		t.Fatalf("UUID = %v, want %v", got, uuid.UUID(raw))
	}
	if got := id.QueryID(); got.Bytes() != raw || got.String() != id.String() {
		t.Fatalf("QueryID = %v (%x), want %s (%x)", got, got.Bytes(), id.String(), raw)
	}
	if id.String() != strings.ToLower(id.String()) {
		t.Fatalf("String = %q, want lowercase", id.String())
	}
	fromBytes, err := ids.WatchIDFromBytes(raw[:])
	if err != nil || fromBytes != id {
		t.Fatalf("WatchIDFromBytes = %v, %v, want %v", fromBytes, err, id)
	}
	fromText, err := ids.ParseWatchID(strings.ToUpper(id.String()))
	if err != nil || fromText != id {
		t.Fatalf("ParseWatchID(upper) = %v, %v, want %v", fromText, err, id)
	}
	if fromText.String() != id.String() {
		t.Fatalf("ParseWatchID(upper).String() = %q, want %q", fromText.String(), id.String())
	}

	var zeros [ids.WatchIDSize]byte
	if _, err := ids.WatchIDFromBytes(zeros[:]); err == nil {
		t.Error("WatchIDFromBytes accepted 16 zero bytes")
	}
	if _, err := ids.WatchIDFromBytes(zeros[:15]); err == nil {
		t.Error("WatchIDFromBytes accepted 15 bytes")
	}
	if _, err := ids.WatchIDFromBytes(make([]byte, 17)); err == nil {
		t.Error("WatchIDFromBytes accepted 17 bytes")
	}
	for _, bad := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		"019512ef000070008000000000000001",
		"{019512ef-0000-7000-8000-000000000001}",
		"urn:uuid:019512ef-0000-7000-8000-000000000001",
		"019512ef-0000-7000-8000-00000000000g",
	} {
		if _, err := ids.ParseWatchID(bad); err == nil {
			t.Errorf("ParseWatchID(%q) succeeded, want error", bad)
		}
	}
}

func TestWatchIDTextMarshaling(t *testing.T) {
	const canonical = "019512ef-0000-7000-8000-000000000002"
	want, err := ids.ParseWatchID(canonical)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("marshal canonical lowercase", func(t *testing.T) {
		got, err := want.MarshalText()
		if err != nil {
			t.Fatalf("MarshalText: %v", err)
		}
		if string(got) != canonical {
			t.Fatalf("MarshalText = %q, want %q", got, canonical)
		}
	})
	t.Run("marshal rejects zero value", func(t *testing.T) {
		var zero ids.WatchID
		if got, err := zero.MarshalText(); err == nil {
			t.Fatalf("zero WatchID.MarshalText succeeded with %q, want error", got)
		}
	})
	for _, tc := range []struct {
		name    string
		input   string
		wantID  ids.WatchID
		wantErr bool
	}{
		{name: "lowercase round-trip", input: canonical, wantID: want},
		{name: "uppercase hex accepted", input: strings.ToUpper(canonical), wantID: want},
		{name: "empty rejected", input: "", wantErr: true},
		{name: "short rejected", input: "019512ef-0000-7000-8000", wantErr: true},
		{name: "non-hex rejected", input: "019512ef-0000-7000-8000-00000000000z", wantErr: true},
		{name: "all zeros rejected", input: "00000000-0000-0000-0000-000000000000", wantErr: true},
		{name: "braced rejected", input: "{" + canonical + "}", wantErr: true},
		{name: "unhyphenated rejected", input: "019512ef000070008000000000000002", wantErr: true},
	} {
		t.Run("unmarshal "+tc.name, func(t *testing.T) {
			sentinel, err := ids.ParseWatchID("019512ef-0000-7000-8000-0000000000ff")
			if err != nil {
				t.Fatal(err)
			}
			got := sentinel
			err = got.UnmarshalText([]byte(tc.input))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("UnmarshalText(%q) succeeded, want error", tc.input)
				}
				if got != sentinel {
					t.Fatalf("UnmarshalText(%q) mutated receiver to %v on error, want unchanged %v", tc.input, got, sentinel)
				}
				return
			}
			if err != nil {
				t.Fatalf("UnmarshalText(%q): %v", tc.input, err)
			}
			if got != tc.wantID {
				t.Fatalf("UnmarshalText(%q) = %v, want %v", tc.input, got, tc.wantID)
			}
			rt, err := got.MarshalText()
			if err != nil || string(rt) != canonical {
				t.Fatalf("round-trip MarshalText = (%q, %v), want (%q, nil)", rt, err, canonical)
			}
		})
	}
}

func FuzzDecodeWatchID(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add(make([]byte, ids.WatchIDSize))
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var id ids.WatchID
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			id, err = ids.WatchIDFromBytes(data)
		})
		if err != nil {
			return
		}
		raw := id.Bytes()
		if !bytes.Equal(raw[:], data) {
			t.Fatalf("round-trip bytes = %x, want %x", raw[:], data)
		}
		if raw == ([ids.WatchIDSize]byte{}) {
			t.Fatal("WatchIDFromBytes accepted all zeros")
		}
		parsed, err := ids.ParseWatchID(id.String())
		if err != nil || parsed != id {
			t.Fatalf("ParseWatchID(%q) = %v, %v, want %v", id.String(), parsed, err, id)
		}
	})
}

func FuzzParseWatchID(f *testing.F) {
	f.Add("019512ef-0000-7000-8000-000000000002")
	f.Add("019512EF-0000-7000-8000-000000000002")
	f.Add("00000000-0000-0000-0000-000000000000")
	f.Add("{019512ef-0000-7000-8000-000000000002}")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		var id ids.WatchID
		var err error
		fuzzcheck.Alloc(t, len(s), func() {
			id, err = ids.ParseWatchID(s)
		})
		if err != nil {
			return
		}
		if id.Bytes() == ([ids.WatchIDSize]byte{}) {
			t.Fatalf("ParseWatchID(%q) accepted all zeros", s)
		}
		if got := id.String(); got != strings.ToLower(s) {
			t.Fatalf("ParseWatchID(%q).String() = %q, want %q", s, got, strings.ToLower(s))
		}
		raw := id.Bytes()
		rt, err := ids.WatchIDFromBytes(raw[:])
		if err != nil || rt != id {
			t.Fatalf("WatchIDFromBytes round-trip = %v, %v, want %v", rt, err, id)
		}
	})
}
