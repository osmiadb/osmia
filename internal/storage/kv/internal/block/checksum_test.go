package block

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
)

func TestTheChecksumIsCRC32C(t *testing.T) {
	// 0xe3069283 is the check value of CRC32C: the CRC of "123456789".
	if got := Checksum([]byte("123456789")); got != 0xe3069283 {
		t.Errorf("Checksum(123456789) = %#08x, want 0xe3069283", got)
	}
	if got := ExtendChecksum(Checksum([]byte("1234")), []byte("56789")); got != 0xe3069283 {
		t.Errorf("ExtendChecksum of two parts = %#08x, want 0xe3069283", got)
	}
}

func TestVerifyFindsAWrongChecksum(t *testing.T) {
	b := []byte("123456789")
	if err := Verify(b, 0xe3069283, "footer"); err != nil {
		t.Errorf("Verify of the right checksum = %v", err)
	}
	if err := Verify(b, 0xe3069284, "footer"); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Errorf("Verify of a wrong checksum = %v, want corrupted data", err)
	}
}

func TestUnsealReturnsTheBodyThatSealSealed(t *testing.T) {
	for _, body := range [][]byte{nil, []byte("body")} {
		phys, sum := Seal(body)
		if phys[0] != byte(MethodNone) || sum != Checksum(phys) {
			t.Fatalf("Seal(%q) = %x, %#08x", body, phys, sum)
		}
		got, err := Unseal(phys, sum)
		if err != nil || !bytes.Equal(got, body) {
			t.Errorf("Unseal(Seal(%q)) = %q, %v", body, got, err)
		}
	}
}

func TestUnsealRefusesABadBlock(t *testing.T) {
	phys, sum := Seal([]byte("body"))
	flipped := bytes.Clone(phys)
	flipped[2] ^= 1
	method := bytes.Clone(phys)
	method[0] = 1
	cases := []struct {
		name string
		phys []byte
		sum  uint32
	}{
		{"a wrong checksum", phys, sum + 1},
		{"a changed byte", flipped, sum},
		{"a block cut short", phys[:3], sum},
		{"no byte", nil, Checksum(nil)},
		{"an unknown compression method", method, Checksum(method)},
	}
	for _, c := range cases {
		if _, err := Unseal(c.phys, c.sum); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("Unseal of %s = %v, want corrupted data", c.name, err)
		}
	}
}

func FuzzUnseal(f *testing.F) {
	phys, _ := Seal([]byte("body"))
	f.Add(phys)
	f.Add([]byte{1, 2})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, phys []byte) {
		sum := Checksum(phys)
		var body []byte
		var err error
		fuzzcheck.Alloc(t, len(phys), func() { body, err = Unseal(phys, sum) })
		if err != nil {
			return
		}
		again, againSum := Seal(body)
		fuzzcheck.SameBytes(t, "physical block", phys, again)
		if againSum != sum {
			t.Fatalf("the checksum of the block sealed again is %#08x, want %#08x", againSum, sum)
		}
	})
}
