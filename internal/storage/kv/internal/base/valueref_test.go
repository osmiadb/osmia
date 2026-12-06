package base

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
)

// storedValueRef is a value reference as the format version 1 stores it.
var storedValueRef = []byte{
	0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, 0x00, // the ID of the value file
	0x0c, 0x0b, 0x0a, 0x09, // the ordinal
	0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, // the size
	0x78, 0x56, 0x34, 0x12, // the checksum
}

func TestDecodeAStoredValueReference(t *testing.T) {
	want := ValueRef{File: 0x01020304050607, Ordinal: 0x090a0b0c, Size: 1 << 20, Checksum: 0x12345678}
	got, err := DecodeValueRef(storedValueRef)
	if err != nil || got != want {
		t.Fatalf("DecodeValueRef = %+v, %v, want %+v", got, err, want)
	}
	if again := AppendValueRef(nil, want); !bytes.Equal(again, storedValueRef) {
		t.Errorf("AppendValueRef = %x, want %x", again, storedValueRef)
	}
}

func TestAValueReferenceOfAWrongLengthIsCorrupted(t *testing.T) {
	for _, b := range [][]byte{nil, storedValueRef[:ValueRefSize-1], append(bytes.Clone(storedValueRef), 0)} {
		_, err := DecodeValueRef(b)
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("DecodeValueRef of %d bytes = %v, want an error of corrupted data", len(b), err)
		}
	}
}

func FuzzDecodeValueRef(f *testing.F) {
	f.Add(storedValueRef)
	f.Add(storedValueRef[:5])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var r ValueRef
		var err error
		fuzzcheck.Alloc(t, len(data), func() { r, err = DecodeValueRef(data) })
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "value reference", data, AppendValueRef(nil, r))
	})
}
