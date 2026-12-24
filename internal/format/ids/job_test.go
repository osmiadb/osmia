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

func TestJobIDConstructorsFormattingAndCompare(t *testing.T) {
	id, err := ids.NewJobID(rand.Reader)
	if err != nil {
		t.Fatalf("NewJobID: %v", err)
	}
	if id.IsZero() {
		t.Fatal("NewJobID returned zero JobID")
	}
	if !(ids.JobID{}).IsZero() {
		t.Fatal("zero JobID reported IsZero() == false")
	}
	if _, err := ids.NewJobID(nil); err == nil {
		t.Error("NewJobID accepted nil reader")
	}
	if _, err := ids.NewJobID(bytes.NewReader(make([]byte, ids.JobIDSize))); err == nil {
		t.Error("NewJobID accepted 16 zero bytes")
	}
	if _, err := ids.NewJobID(bytes.NewReader([]byte{1, 2, 3})); err == nil {
		t.Error("NewJobID accepted short reader")
	}

	raw := id.Bytes()
	var _ dberr.Named = id
	if got := id.IdentName(); got != id.String() {
		t.Fatalf("IdentName = %q, want %q", got, id.String())
	}
	if got := id.UUID(); got != uuid.UUID(raw) {
		t.Fatalf("UUID = %v, want %v", got, uuid.UUID(raw))
	}
	if id.String() != strings.ToLower(id.String()) {
		t.Fatalf("String = %q, want lowercase", id.String())
	}

	fromBytes, err := ids.JobIDFromBytes(raw[:])
	if err != nil || fromBytes != id {
		t.Fatalf("JobIDFromBytes = %v, %v, want %v", fromBytes, err, id)
	}
	fromText, err := ids.ParseJobID(strings.ToUpper(id.String()))
	if err != nil || fromText != id {
		t.Fatalf("ParseJobID(upper) = %v, %v, want %v", fromText, err, id)
	}
	if fromText.String() != id.String() {
		t.Fatalf("ParseJobID(upper).String() = %q, want %q", fromText.String(), id.String())
	}

	var zeros [ids.JobIDSize]byte
	if _, err := ids.JobIDFromBytes(zeros[:]); err == nil {
		t.Error("JobIDFromBytes accepted 16 zero bytes")
	}
	if _, err := ids.JobIDFromBytes(zeros[:15]); err == nil {
		t.Error("JobIDFromBytes accepted 15 bytes")
	}
	if _, err := ids.JobIDFromBytes(make([]byte, 17)); err == nil {
		t.Error("JobIDFromBytes accepted 17 bytes")
	}
	for _, bad := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		"019512ef000070008000000000000001",
		"{019512ef-0000-7000-8000-000000000001}",
		"urn:uuid:019512ef-0000-7000-8000-000000000001",
		"019512ef-0000-7000-8000-00000000000g",
	} {
		if _, err := ids.ParseJobID(bad); err == nil {
			t.Errorf("ParseJobID(%q) succeeded, want error", bad)
		}
	}

	lo, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	hi, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000002")
	if err != nil {
		t.Fatal(err)
	}
	if got := lo.Compare(hi); got >= 0 {
		t.Errorf("lo.Compare(hi) = %d, want < 0", got)
	}
	if got := hi.Compare(lo); got <= 0 {
		t.Errorf("hi.Compare(lo) = %d, want > 0", got)
	}
	if got := lo.Compare(lo); got != 0 {
		t.Errorf("lo.Compare(lo) = %d, want 0", got)
	}
}

func TestJobIDTextMarshaling(t *testing.T) {
	const canonical = "019512ef-0000-7000-8000-000000000003"
	want, err := ids.ParseJobID(canonical)
	if err != nil {
		t.Fatal(err)
	}
	got, err := want.MarshalText()
	if err != nil || string(got) != canonical {
		t.Fatalf("MarshalText = (%q, %v), want (%q, nil)", got, err, canonical)
	}
	if _, err := (ids.JobID{}).MarshalText(); err == nil {
		t.Fatal("zero JobID.MarshalText succeeded, want error")
	}
	sentinel, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000ff")
	if err != nil {
		t.Fatal(err)
	}
	dst := sentinel
	if err := dst.UnmarshalText([]byte("00000000-0000-0000-0000-000000000000")); err == nil {
		t.Fatal("UnmarshalText accepted all zeros")
	}
	if dst != sentinel {
		t.Fatalf("UnmarshalText mutated receiver to %v on error", dst)
	}
	if err := dst.UnmarshalText([]byte(strings.ToUpper(canonical))); err != nil || dst != want {
		t.Fatalf("UnmarshalText(upper) = (%v, %v), want (%v, nil)", dst, err, want)
	}
}

func FuzzDecodeJobID(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add(make([]byte, ids.JobIDSize))
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var id ids.JobID
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			id, err = ids.JobIDFromBytes(data)
		})
		if err != nil {
			return
		}
		raw := id.Bytes()
		if !bytes.Equal(raw[:], data) {
			t.Fatalf("round-trip bytes = %x, want %x", raw[:], data)
		}
		if id.IsZero() {
			t.Fatal("JobIDFromBytes accepted all zeros")
		}
		parsed, err := ids.ParseJobID(id.String())
		if err != nil || parsed != id {
			t.Fatalf("ParseJobID(%q) = %v, %v, want %v", id.String(), parsed, err, id)
		}
	})
}

func FuzzParseJobID(f *testing.F) {
	f.Add("019512ef-0000-7000-8000-000000000003")
	f.Add("019512EF-0000-7000-8000-000000000003")
	f.Add("00000000-0000-0000-0000-000000000000")
	f.Add("{019512ef-0000-7000-8000-000000000003}")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		var id ids.JobID
		var err error
		fuzzcheck.Alloc(t, len(s), func() {
			id, err = ids.ParseJobID(s)
		})
		if err != nil {
			return
		}
		if id.IsZero() {
			t.Fatalf("ParseJobID(%q) accepted all zeros", s)
		}
		if got := id.String(); got != strings.ToLower(s) {
			t.Fatalf("ParseJobID(%q).String() = %q, want %q", s, got, strings.ToLower(s))
		}
		raw := id.Bytes()
		rt, err := ids.JobIDFromBytes(raw[:])
		if err != nil || rt != id {
			t.Fatalf("JobIDFromBytes round-trip = %v, %v, want %v", rt, err, id)
		}
	})
}
