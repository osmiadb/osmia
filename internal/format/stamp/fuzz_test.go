package stamp

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzParseAndVerifyStamp(f *testing.F) {
	dbID, err := ids.DatabaseIDFromBytes([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	if err != nil {
		f.Fatal(err)
	}
	histID, err := ids.HistoryIDFromBytes([]byte{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1})
	if err != nil {
		f.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, 1, histID)
	if err != nil {
		f.Fatal(err)
	}
	var keyBytes [SigningKeySize]byte
	for i := range keyBytes {
		keyBytes[i] = byte(i + 1)
	}
	key, err := DecodeSigningKey(keyBytes[:])
	if err != nil {
		f.Fatal(err)
	}
	validTok, err := Encode(dh, key, 42)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(validTok)
	f.Add("")
	f.Add("s2." + validTok[3:])
	f.Add(validTok[:EncodedLen-1])
	f.Add(validTok + "0")
	f.Add(validTok[:EncodedLen-1] + "A")

	f.Fuzz(func(t *testing.T, raw string) {
		fuzzcheck.Alloc(t, len(raw), func() {
			p, perr := Parse(raw)
			if perr != nil {
				return
			}
			s, verr := p.Verify(key)
			if verr != nil {
				return
			}
			again, eerr := Encode(p.DatabaseHistory(), key, s)
			if eerr != nil {
				t.Fatalf("re-encode verified stamp: %v", eerr)
			}
			fuzzcheck.SameBytes(t, "stamp", []byte(raw), []byte(again))
		})
	})
}

func FuzzDecodeSigningKey(f *testing.F) {
	var valid [SigningKeySize]byte
	for i := range valid {
		valid[i] = byte(i + 1)
	}
	var zero [SigningKeySize]byte
	f.Add(valid[:])
	f.Add(zero[:])
	f.Add([]byte(nil))
	f.Add(valid[:SigningKeySize-1])
	f.Add(append(append([]byte(nil), valid[:]...), 1))

	f.Fuzz(func(t *testing.T, raw []byte) {
		fuzzcheck.Alloc(t, len(raw), func() {
			k, err := DecodeSigningKey(raw)
			if err != nil {
				return
			}
			got := k.Bytes()
			fuzzcheck.SameBytes(t, "stamp signing key", raw, got[:])
		})
	})
}
