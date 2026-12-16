package catalog

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
)

func TestControlStateIsZeroWithoutItsKey(t *testing.T) {
	values := map[string][]byte{}
	get := Get(func(key []byte) ([]byte, bool, error) {
		v, ok := values[string(key)]
		return v, ok, nil
	})
	if s, err := get.ControlState(); err != nil || s != (ControlState{}) {
		t.Fatalf("ControlState of a catalog with no control_state key = %+v, %v, want the zero state", s, err)
	}
	for _, want := range []ControlState{{OutboxPaused: true}, {}} {
		v, err := EncodeControlState(want)
		if err != nil {
			t.Fatal(err)
		}
		values[string(keyspace.ControlStateKey())] = v
		if s, err := get.ControlState(); err != nil || s != want {
			t.Fatalf("ControlState = %+v, %v, want %+v", s, err, want)
		}
	}
	values[string(keyspace.ControlStateKey())] = []byte{0xff}
	if _, err := get.ControlState(); err == nil {
		t.Fatal("ControlState decoded a value that is not a ControlState")
	}
	broken := errors.New("the read failed")
	get = func([]byte) ([]byte, bool, error) { return nil, false, broken }
	if _, err := get.ControlState(); !errors.Is(err, broken) {
		t.Fatalf("ControlState = %v, want the error of the read", err)
	}
}

// FuzzDecodeControlState decodes the bytes as the value of the
// control_state key. A state that it takes encodes and decodes to the same
// state.
func FuzzDecodeControlState(f *testing.F) {
	for _, s := range []ControlState{{}, {OutboxPaused: true}} {
		v, err := EncodeControlState(s)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, value []byte) {
		s, err := DecodeControlState(value)
		if err != nil {
			return
		}
		again, err := EncodeControlState(s)
		if err != nil {
			t.Fatalf("EncodeControlState of the decoded %+v: %v", s, err)
		}
		if got, err := DecodeControlState(again); err != nil || got != s {
			t.Errorf("the decoded %+v encodes and decodes to %+v, %v", s, got, err)
		}
	})
}
